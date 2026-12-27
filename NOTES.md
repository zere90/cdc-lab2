# Notes

Team: Zhussupbekova Zere, IT-2401 (solo). All parts are done, including the bonus Part 6.

**How to run my image:**

```bash
IMAGE=ghcr.io/zere90/cdc-lab2:$(git rev-parse HEAD) docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'     # node-a
curl localhost:8003/log                                 # node-c
```

node-a, node-b and node-c listen on ports 8001, 8002 and 8003. `docker compose down` stops them.

**One design decision and why:**

Every node has one queue and one sender thread for each other node, and everything goes through it: chat messages, writes,
transfers and snapshot markers. The sender removes messages from the queue only after the other node has answered, and otherwise
sends them again. If only the answer was lost, the same message arrives twice, so messages are numbered and the receiver ignores
numbers it already has. Together this gives a FIFO channel that delivers exactly once, even after a network failure.

I chose one shared queue because the Chandy-Lamport snapshot needs FIFO channels. A transfer sent before a marker must arrive before
it, or the money would be missing from the snapshot. It also keeps clients fast: a request only adds to the queue and never waits for
the network. The price is that one failed send holds back everything behind it for that node.

**One bug I had, how I found it, and a link to the commit that fixed it:**

The server trusted the client. `POST /say` without `text` crashed the request, so the client got no answer at all. Worse, a write with
a broken `context` such as `{"node-b": "x"}` was stored and sent to the other nodes. The given tests did not show this, because they
only send correct requests. It was found by sending wrong requests on purpose. Now they get status 400 and nothing is stored.

Fix: https://github.com/zere90/cdc-lab2/commit/f552371c0e1f18455e1afc8852c480862bbdb72f
