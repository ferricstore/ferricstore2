# ADR-071: A connection the server ends says goodbye

Status: accepted (2027-01-02). A bug fix, found by a test that failed on a busy Mac. The design is solo; another agent reviews
the code before it is merged. It extends what [ADR-063](063-a-member-lets-no-one-in-before-it-knows-its-users.md) does for a client that is turned away at the door to
every connection of the native protocol that the server ends.

## Context

The server ends a connection when its login ends or is revoked (ADR-062), at the idle timeout, after bytes that are no
request, after `QUIT`, and for a client that protected mode turns away. It stops reading, answers what is under way, writes
the answers and closes.

What the client had sent by then and the server had not read was still in the system's buffer. A system that is told to close
a connection with unread bytes does not end it, it **resets** it: what it had still to send is thrown away. So:

- a client with many requests under way lost answers the server had written. In the test, a worker with 4,096 claims waiting was
  given 3,948 answers and got 1,841;
- a client on a Mac was not always told. In the test its side still stood as open twenty seconds later, when the server's was
  gone, and the client went on waiting.

Nothing ran for a login after it ended: the server had let go of the connection, and only the client did not know.

A TLS client was told even less. TLS ends a connection with a message of its own (`close_notify`), so that a client can tell an
end from a connection cut by someone else. The server never sent it, and a strict client saw each end as an error.

## Decision

**With every answer written, the server tells the client the end, and reads on until the client hangs up.** What it reads
is dropped; nothing of it runs. Over TLS the end is told as TLS tells it. A client that is done sending is told too, before the
connection closes, also when its last answer filled the way and the end has to wait for it.

**A connection that says goodbye writes nothing else and holds nothing.** What it read of a request is given back as soon as it reads
no more, and not only when its last answer is there, which may take a while. What it had reserved goes back before it reads on. A server
that stops meanwhile does not tell it so: it would write after the end.

**It reads on for a second at most**, the time a client that is turned away has, and a client can send **no more than it may have
under way** (`InFlight::bytes`), or 64 KiB when it never signed in. After either the connection closes as before. Until
then it keeps its place among the connections.

A connection that cannot go on is still dropped at once: one whose client reads none of its answers, and one past its limit
of answers. There is nobody to say goodbye to.

## Consequences

- A client that hangs up, or does so when it is told, costs the server two system calls and no timer.
- A client that stays and is silent holds its place a second longer than before, and no buffers.
- A server that is given less than a second to stop may count a connection that is still saying goodbye among those it had to
  cut off. Its client has all its answers.
- A client may still be reset when it goes on sending for longer than a second, or sends more than it may have under way.
- The HTTP listener is not changed: `hyper` decides there how a connection closes.

## Alternatives

- **Only tell the end, and close.** The unread bytes still reset the connection.
- **Let the system wait (`SO_LINGER`).** It waits for what is to be sent, and does not read, so it resets all the same.
- **Read on without a limit of bytes.** A second of a fast client is gigabytes. What it may have under way is what an honest client
  can have sent before it is told.

## Tests

`tls/tests/goodbye.rs`, with the clock standing still: the end is told at once and the connection is left after exactly a second;
a client that hangs up is left at once; what it goes on sending is read up to its limit, for one that signed in and for one that was turned away; a
TLS client reads a clean end; the end that has to wait is sent; a stop in between writes nothing; what 2 MiB of requests held is given
back at once, also while an answer is still to come. `tests/session/goodbye.rs`, over real sockets: a client that sent 200 requests, then half a
megabyte of what is no request, reads 200 answers and the end; a client that stays gives its place to the next. Before the change each failed but the two that hold what must
not change. The test that found it, `a_connection_closes_with_its_login_in_the_middle_of_a_request`, failed in up to 22 of 24
copies run at once, and then passed in 80 of 80.
