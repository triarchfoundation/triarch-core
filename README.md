# Triarch Core

*This is only for my notes, to keep noted what is already implemented in Triarch.*

Start the server, `triarch-core > cmd/triarch-server/main.go`

**Register** an agent node, `triarch-agent > main.go register`
    it requires mandatory attributes, `--node-id` and `--address`

To **deregister** a node from the server, `triarch-agent > main.go deregister`
    it requires a mandatory attribute, `--node-id`

All the nodes details are stored in <u>BoltDB</u> in root of triarch-core.

To **list** all the agent nodes, `triarch-agent > main.go list`

All the agent interactions are logged in the server output.
