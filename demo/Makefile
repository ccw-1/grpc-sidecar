CC ?= cc
CFLAGS ?= -std=c11 -O2 -Wall -Wextra -Wpedantic

ROOT := ..
SIDECAR := $(ROOT)/grpc-sidecar
APP := c-demo
SERVER := greeter-server

.PHONY: all clean

all: $(SIDECAR) $(SERVER) $(APP)

$(SIDECAR): $(wildcard $(ROOT)/*.go)
	cd $(ROOT) && go build -o grpc-sidecar .

$(SERVER): server/main.go
	go build -o $(SERVER) ./server

$(APP): app.c
	$(CC) $(CFLAGS) -o $(APP) app.c

clean:
	rm -f $(APP) $(SERVER)
