# ctx-reap

ctx-reap manages the history sent to a model during a conversation. It reduces the active prompt while preserving access to details the agent may need again.

## Language

**Tool exchange**  
One or more assistant tool calls and their matching results. The exchange is closed once every call has a result and the assistant has completed the turn.

**Collection**  
Reducing the prompt projection by compacting closed tool exchanges. A collection mode selects when and how this happens.

**Prompt projection**  
The ordered instructions, tools, and messages presented to the provider for a request. It can contain compacted representations of conversation history.

**Branch**  
A conversation history identified by the digest chain of its original messages. A request that extends the chain continues the branch, and one that diverges forks a new branch.

**Owner**  
The credential scope for branches and archived content, derived from the request's authorization.

**Epoch**  
A span of requests on one branch in which the prompt projection may grow by appending. An epoch boundary is the point at which earlier projected content may be revised.

**Override**  
A replacement of one original message with one or more projected messages, committed at an epoch boundary.

**Archive**  
The retained original content of compacted tool results.

**Receipt**  
A compact representation of a tool result that identifies its archived original.

**Summary**  
A receipt that also carries lines of the archived result, quoted exactly with their original line numbers, and marks the lines it leaves out.  
_Avoid_: digest, abstract

**Recall**  
Retrieval of a bounded excerpt from an archived tool result for use in a later turn.

**Internal turn**  
Recall calls and results that the proxy resolved locally and kept in the projection while withholding them from the client.
