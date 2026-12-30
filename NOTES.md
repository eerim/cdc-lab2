# Notes

Team: Aigerim Kabidenova

**How to run my image:**
Make sure Docker Desktop is running. To pull the image, use the following command from the project directory:
```bash
docker pull --platform linux/amd64 ghcr.io/eerim/cdc-lab2:$(git rev-parse HEAD)
```

To start one node:

```bash
docker run --platform linux/amd64 -p 8000:8000 \
-e NODE_ID=node-a \
-e PEERS=node-b:8000,node-c:8000 \
ghcr.io/eerim/cdc-lab2:$(git rev-parse HEAD)
```

For communication between all three nodes, they must run on the same Docker network with their corresponding names and peers.

**One design decision and why:**

I decided to use a separate queue for each peer when sending money transfers and snapshot markers. This keeps messages in FIFO order. For example, if a node sends money before a marker, the receiver should get the money first. Otherwise, the snapshot could contain an incorrect total balance.

**One bug I had, how I found it, and a link to the commit that fixed it:**

While reviewing the code for Part 3, I noticed that incoming messages were added to the log immediately. During a network failure, a node could receive an answer before the original question. I fixed this by adding a pending list and a seen dictionary. Now the node checks whether all required messages are already in the log before showing a new message

[Fix commit](https://github.com/eerim/cdc-lab2/commit/df58994)