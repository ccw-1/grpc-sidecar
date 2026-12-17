#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

struct sidecar {
	pid_t pid;
	FILE *to;
	FILE *from;
};

static void json_escape(const char *input, char *output, size_t capacity)
{
	size_t used = 0;
	const unsigned char *p = (const unsigned char *)input;

	while (*p != '\0') {
		const char *escaped = NULL;
		char unicode[7];

		switch (*p) {
		case '"': escaped = "\\\""; break;
		case '\\': escaped = "\\\\"; break;
		case '\b': escaped = "\\b"; break;
		case '\f': escaped = "\\f"; break;
		case '\n': escaped = "\\n"; break;
		case '\r': escaped = "\\r"; break;
		case '\t': escaped = "\\t"; break;
		default: break;
		}

		if (escaped == NULL && *p < 0x20) {
			snprintf(unicode, sizeof(unicode), "\\u%04x", (unsigned int)*p);
			escaped = unicode;
		}

		if (escaped != NULL) {
			size_t length = strlen(escaped);
			if (used + length >= capacity) {
				break;
			}
			memcpy(output + used, escaped, length);
			used += length;
		} else {
			if (used + 1 >= capacity) {
				break;
			}
			output[used++] = (char)*p;
		}
		p++;
	}
	output[used] = '\0';
}

static int start_sidecar(
	struct sidecar *sidecar,
	const char *path,
	const char *target
)
{
	int to_child[2];
	int from_child[2];
	pid_t pid;

	if (pipe(to_child) != 0) {
		perror("pipe");
		return -1;
	}
	if (pipe(from_child) != 0) {
		perror("pipe");
		close(to_child[0]);
		close(to_child[1]);
		return -1;
	}

	pid = fork();
	if (pid < 0) {
		perror("fork");
		close(to_child[0]);
		close(to_child[1]);
		close(from_child[0]);
		close(from_child[1]);
		return -1;
	}

	if (pid == 0) {
		dup2(to_child[0], STDIN_FILENO);
		dup2(from_child[1], STDOUT_FILENO);
		close(to_child[0]);
		close(to_child[1]);
		close(from_child[0]);
		close(from_child[1]);
		execl(path, path, "-target", target, "-reflect", "-insecure", (char *)NULL);
		perror("exec grpc-sidecar");
		_exit(127);
	}

	close(to_child[0]);
	close(from_child[1]);
	sidecar->pid = pid;
	sidecar->to = fdopen(to_child[1], "w");
	sidecar->from = fdopen(from_child[0], "r");
	if (sidecar->to == NULL || sidecar->from == NULL) {
		perror("fdopen");
		if (sidecar->to != NULL) {
			fclose(sidecar->to);
		}
		if (sidecar->from != NULL) {
			fclose(sidecar->from);
		}
		kill(pid, SIGTERM);
		waitpid(pid, NULL, 0);
		return -1;
	}
	return 0;
}

static int send_line(struct sidecar *sidecar, const char *line)
{
	if (fputs(line, sidecar->to) == EOF ||
	    fputc('\n', sidecar->to) == EOF ||
	    fflush(sidecar->to) == EOF) {
		perror("write to sidecar");
		return -1;
	}
	return 0;
}

static int wait_until_ready(struct sidecar *sidecar)
{
	char *line = NULL;
	size_t capacity = 0;
	ssize_t length;

	length = getline(&line, &capacity, sidecar->from);
	if (length < 0) {
		fprintf(stderr, "sidecar exited before sending ready\n");
		free(line);
		return -1;
	}
	if (strstr(line, "\"type\":\"ready\"") == NULL) {
		fprintf(stderr, "unexpected first frame: %s", line);
		free(line);
		return -1;
	}
	printf("sidecar is ready\n");
	free(line);
	return 0;
}

static int extract_json_string(
	const char *json,
	const char *key,
	char *output,
	size_t capacity
)
{
	char pattern[128];
	const char *p;
	size_t used = 0;

	snprintf(pattern, sizeof(pattern), "\"%s\":\"", key);
	p = strstr(json, pattern);
	if (p == NULL) {
		return 0;
	}
	p += strlen(pattern);

	while (*p != '\0' && *p != '"') {
		unsigned char c = (unsigned char)*p++;
		if (c == '\\') {
			c = (unsigned char)*p++;
			switch (c) {
			case 'n': c = '\n'; break;
			case 'r': c = '\r'; break;
			case 't': c = '\t'; break;
			case 'b': c = '\b'; break;
			case 'f': c = '\f'; break;
			case 'u':
				c = '?';
				for (int i = 0; i < 4 && *p != '\0'; i++) {
					p++;
				}
				break;
			default: break;
			}
		}
		if (used + 1 < capacity) {
			output[used++] = (char)c;
		}
	}
	output[used] = '\0';
	return 1;
}

static int read_until_end(struct sidecar *sidecar, const char *label)
{
	char *line = NULL;
	size_t capacity = 0;
	ssize_t length;
	int result = -1;

	while ((length = getline(&line, &capacity, sidecar->from)) >= 0) {
		if (strstr(line, "\"type\":\"error\"") != NULL) {
			fprintf(stderr, "%s error: %s", label, line);
			result = 1;
			break;
		}
		if (strstr(line, "\"type\":\"message\"") != NULL) {
			char message[2048];
			if (extract_json_string(line, "message", message, sizeof(message))) {
				printf("%s: %s\n", label, message);
			}
		}
		if (strstr(line, "\"type\":\"end\"") != NULL) {
			if (strstr(line, "\"code\":\"OK\"") == NULL) {
				fprintf(stderr, "%s failed: %s", label, line);
				result = 1;
			} else {
				result = 0;
			}
			break;
		}
	}
	free(line);
	return result;
}

static int call_unary(struct sidecar *sidecar, const char *name)
{
	char escaped[1024];
	char request[4096];

	json_escape(name, escaped, sizeof(escaped));
	snprintf(
		request,
		sizeof(request),
		"{\"v\":1,\"id\":\"hello\",\"type\":\"call\","
		"\"method\":\"/demo.Greeter/SayHello\","
		"\"body\":{\"name\":\"%s\"},\"timeout_ms\":5000}",
		escaped
	);
	if (send_line(sidecar, request) != 0) {
		return -1;
	}
	return read_until_end(sidecar, "greeting");
}

static int call_streaming(struct sidecar *sidecar, const char *name)
{
	char escaped[1024];
	char request[4096];

	json_escape(name, escaped, sizeof(escaped));
	snprintf(
		request,
		sizeof(request),
		"{\"v\":1,\"id\":\"watch\",\"type\":\"open\","
		"\"method\":\"/demo.Greeter/Watch\",\"timeout_ms\":5000}"
	);
	if (send_line(sidecar, request) != 0) {
		return -1;
	}
	snprintf(
		request,
		sizeof(request),
		"{\"v\":1,\"id\":\"watch\",\"type\":\"send\","
		"\"body\":{\"name\":\"%s\",\"count\":3}}",
		escaped
	);
	if (send_line(sidecar, request) != 0) {
		return -1;
	}
	snprintf(
		request,
		sizeof(request),
		"{\"v\":1,\"id\":\"watch\",\"type\":\"close\"}"
	);
	if (send_line(sidecar, request) != 0) {
		return -1;
	}
	return read_until_end(sidecar, "watch");
}

static int finish_sidecar(struct sidecar *sidecar)
{
	int status;

	if (sidecar->to != NULL) {
		fclose(sidecar->to);
		sidecar->to = NULL;
	}
	if (sidecar->from != NULL) {
		char *line = NULL;
		size_t capacity = 0;
		while (getline(&line, &capacity, sidecar->from) >= 0) {
		}
		free(line);
		fclose(sidecar->from);
		sidecar->from = NULL;
	}
	if (waitpid(sidecar->pid, &status, 0) < 0) {
		perror("waitpid");
		return -1;
	}
	if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
		fprintf(stderr, "sidecar did not exit cleanly\n");
		return -1;
	}
	return 0;
}

int main(int argc, char **argv)
{
	const char *name = argc > 1 ? argv[1] : "world";
	const char *sidecar_path = argc > 2 ? argv[2] : "../grpc-sidecar";
	const char *target = argc > 3 ? argv[3] : "127.0.0.1:50051";
	struct sidecar sidecar = {0};
	int failed = 0;

	signal(SIGPIPE, SIG_IGN);
	if (start_sidecar(&sidecar, sidecar_path, target) != 0) {
		return 1;
	}
	if (wait_until_ready(&sidecar) != 0) {
		finish_sidecar(&sidecar);
		return 1;
	}

	if (call_unary(&sidecar, name) != 0) {
		failed = 1;
	}
	if (call_streaming(&sidecar, name) != 0) {
		failed = 1;
	}
	if (finish_sidecar(&sidecar) != 0) {
		failed = 1;
	}
	return failed ? 1 : 0;
}