# ADR-069: An old value goes when nothing names it

Status: accepted (2026-12-31). For [issue 58](https://github.com/ferricstore/ferricstore2/issues/58): the values a
running Flow replaced were never freed. The user approved the rule ("free an old value once no event left in the history
names it. Values that another Flow points at stay, and so does everything a rewind needs"). The design is solo; another
agent reviews the code before it is merged. This is the second design: the first, in which each member freed by itself at
each change, lost values (see Alternatives). It adds format level 6 to [ADR-047](047-a-format-level-for-rolling-upgrades.md). Amends [ADR-016](016-finished-flows-on-disk.md), phase C, which kept every old
value until its Flow was removed, and [ADR-055](055-a-flow-and-a-round-fit-the-log.md), which left their number without a
limit.

## Context

A Flow that gets a new payload, result, error or named value keeps the old one, so that its reference reads on,
`FLOW.HISTORY` shows it and `FLOW.REWIND` brings it back. The history has a limit, `HISTORY_MAX_EVENTS`. The old
values had none: they stayed until the Flow's retention removed it, and that starts when a Flow ends. So a Flow
that runs for months and changes its payload every minute kept every payload it ever had, whatever its history was limited to, in
the log's snapshots and in value files that could never go. A schedule is such a Flow too: it keeps 100 events, and wrote its
definition anew each time it fired.

This was a decision, not an oversight (audit gap G37). FerricStore on Elixir then kept an old value readable until
retention. Its later versions release the values that only events outside the history used, so the two are alike again.

## Decision

**A replaced value stays while something names it, and is freed after that.** What names it:

1. **An event of its Flow's history.** Each event names the payload, result, error and named values the Flow had then, and what
   was attached to it. A rewind goes to an event there is, and brings back what that event names, so nothing it needs can be gone.
2. **The Flow itself**, that attached one of its own old values (`value_refs`, `payload_ref`).
3. **Another Flow** that was given its reference, until that Flow is removed. The shard knows these already, in snapshots
   too: it keeps what they hold when the value's own Flow is removed (audit gap G10).

**A look comes when the history is full**, after a change of any kind that adds an event, a claim too. Before that no event has gone,
so each value is named. A look reads the history once, so it does not come with each change of a Flow with much to read:
it comes at one in `max(events kept, values it has) / 8` of its versions, rounded up. With up to 8 of both that is each
change, and exactly what is named is kept. Beyond, about an eighth more old values are there than events. Which versions it is, a hash
of the version says: with a fixed beat all looks could fall on one kind of change.

**A change only notes its Flow; the shard frees at the end of its round.** A round takes many changes. One of them can give a value
to a Flow that a later one makes: a parent that starts a child with one of its old values, by the very event that has its history let go of it.
At the end of the round every Flow of it holds what it was given.

**Only the node that decides changes decides this. Who applies a log frees what the log says, and no more.** The log can be one that
0.2.18 wrote. It kept every value, so it may have given an old one to a Flow further on in the log. And a leader can know a holder
that its members do not: a unit of a batch that was taken back leaves what it held until the leader restarts. So:

- **In a group** the leader logs which values it freed: `Unnamed`, with the Flow and the versions, in records of about 256 KiB. A
  member removes those and does not look itself. An older release cannot read this record, so it is **format level 6**: a group that
  was upgraded frees nothing until `CLUSTER.UPGRADE FINALIZE`, and a new group does it from the start. A round can be several entries
  of the group's log (ADR-055), so a member may have a Flow that finished on disk before it hears of its values: it takes the
  Flow back, and writes it without them.
  How a Flow is written does not change, so a pack of the archive goes on saying level 5 (ADR-068), and 0.2.18 reads it.
- **A node of its own** logs nothing about it, so no stored form changes and 0.2.18 can take its data back. After a restart its log
  brings back what it had freed. It keeps that until it has read all of the log, so that a Flow further on can hold it, and
  then looks through the Flows that would have been looked through, those too that finished and went to disk meanwhile.

**An event that cannot be read frees nothing.** It might name any value.

**A unit of a batch that is taken back frees nothing**: its Flows are looked through only if another change of the round asks for it.

**A named value's version never comes back.** It was one above the highest its name had among the values kept. With old ones gone
that could be a number that some reference still has. So a Flow that may have freed one, which is one with more versions than events to
keep, gives a new value at least the Flow's own version. That is above all its values ever had. A version may
therefore rise by more than one.

**A value has one reference.** `is this value held?` is asked by the text of its reference. `:01` read as `:1`, and base64 with stray
bits at its end was taken, so a Flow could hold a value by a text that nobody would ask for. Such texts are no references
any more. No answer of a node has ever had one.

**What a finished Flow had not freed yet goes with it**, when its retention ends or the archive takes it (ADR-068).

### How a history is read

In memory only the newest list of named values is there in full; an older event says what the list before it had in other
places (ADR-058). So the walk goes from the newest back, keeps one list, puts each difference into it, and reads
the entries the difference is in. It makes no terms and no copy of a list for each event. The rest of an event is
three numbers.

## Measured

Apple M4 Max, the leader of a group at level 6 that decides one change to a round, without disk or network, while other work had the
machine under a load of about 30 on 16 cores. In µs for each change: the whole of it, and what looking, freeing and
logging that took of it.

| Events kept | A new payload | 1 named value | one of 5 | one of 50 | one of 500 |
|---|---|---|---|---|---|
| 5 | 3.9, 1.1 | 6.4, 2.4 | 9.6, 3.8 | 15.5, 2.5 | 60, 1.7 |
| 100 | 3.9, 1.1 | 6.9, 2.5 | 9.9, 3.6 | 21, 6.4 | 69, 2.1 |
| 1,000 | 4.1, 0.9 | 10.6, 2.2 | 14.1, 2.7 | 25, 5.0 | 72, 4.5 |
| 10,000 | 9.9, 1.2 | 54, 3.3 | 62, 4.1 | 87, 5.2 | |

A change of a Flow without old values, or with a history that is not full, asks that and does no more.

**One look at a long history is a pause of its shard.** The longest seen: up to 0.6 ms with 100 events, 3 ms with 1,000 and 18 ms with
10,000. With 100,000 events, measured with the first design, whose look is the same, at a load of 150: 33 ms with new payloads and 151 ms
with a named value. It comes once in about 12,500 changes there, and each of those takes 0.14 and 1.1 ms itself, since the oldest event
is cut from the front of the history. Who wants short pauses keeps fewer events.

On disk: 90 payloads of 1 MB, 3 events kept. 94 MB of value files before and after two snapshots without this decision, less than 40 MB
with it (`the_disk_gets_the_room_of_old_values_back`).

## Alternatives

- **Free what the event that leaves named**, at each change. It has to know that no later event names it too, which takes the
  same walk, or a count beside each value that images, members and replay would all have to keep right.
- **By version**: free all that is below what the oldest event names. A rewind brings an old version back, and an attached
  value may be of any version, so the oldest event does not have the lowest.
- **A limit of its own**, such as the newest 100 values of a name. It would take away what an event names, which is what gap G37
  was about, or keep what nothing does.
- **Each member decides by itself**, right after each change, and the log says nothing. This was built first. All members decide the same
  as long as they know the same, and they do not. A node that went from 0.2.18 to this and back and here again lost 8 and 30 values
  that Flows still pointed at: what it read from the log was freed before the Flow came that was given it. A child lost
  the old payload it was started with. Direct changes, which do not take the general way, never looked.
- **The leader logs only that it looked**, and each member looks then. A smaller record. A member can miss a holder that the leader
  knows, and then frees what the leader still has.
- **A node of its own logs it too.** Its log would need the new form, and it could not go back to 0.2.18, for nothing but some memory
  while it starts.
- **An option to keep all**, as before. Nobody asked for it. Who needs a value for longer can attach it or put a shared one.

## Consequences

- **A program that saved a reference to an old value and reads it after its event left the history gets nothing** where it got the
  value. The docs say now [how long a value stays](../commands/values-and-signals.md#how-long-a-replaced-value-stays) and what to do
  to keep one.
- **The default keeps 100,000 events**, and so as many payloads. Who replaces large values often should set fewer.
- **A value file goes when nothing in it is needed**, and it has the values of all Flows of the node, 64 MiB of them. One value that a
  Flow holds for a year keeps its whole file for a year. Files are not packed anew. A node of its own deletes one after
  the next snapshot (ADR-016).
- **A node of its own that is upgraded frees at the first look of each Flow** what it kept for no reason. A Flow that nothing changes
  any more keeps what it has until it is removed.
- **A group that is upgraded frees nothing until `FINALIZE`**, and can go back to 0.2.18 until then. After it, it cannot.
- **A node of its own that goes back to 0.2.18** keeps all from there on. That release gives a named value one more than the highest it
  has of that name, and that can be a version that a freed one had.
- **While a node of its own reads its log**, it takes the memory of what it had freed since the last snapshot.
- **A schedule's target is not held**: it could name a Flow's value before this as well, and lose it when that Flow was removed. The
  docs send it to shared values.

## Tests

Those of the second design were written first and failed on the first design. Of those of the first, the disk's and the one with more
events fail with the freeing taken out. The rewind passed before and has to go on passing.

- `a_flow_keeps_the_old_values_it_needs_and_no_other_whatever_clients_do`: random commands on a leader and a member with 1, 2, 5
  and 8 events, at levels 1, 3 and 6. What is kept is compared with what the events name, read the long way, and every Flow reads each value
  that it was given. With it `a_member_has_the_flow_its_leader_has_whatever_clients_do`, which compares whole images and saw values
  attached to their own Flow for the first time.
- `changed::tests::freed`: a group frees nothing before level 6, and goes on from the same after another member leads; a log
  that gave an old value to a Flow later on; a node of its own logs nothing, and has the same after it read its log; a direct retry says what
  it freed; a record for a Flow that is not there; more freed values than one record takes. `freed_on_disk`: the same for a Flow that
  finished and is on its way to disk, there, or read back, on a member and on a node that read its log.
- `a_unit_that_is_taken_back_frees_nothing`.
- `queue_node::old_values`: a node, its log, its snapshots, its disk; a value that another Flow points at; a child started with an
  old payload that its parent's history lets go of by that; changes of every kind after the value; a rewind to each event there is and back;
  names after a rewind; more events and more values than 8.
- `a_list_read_by_what_changed_gives_what_it_has_and_the_last_had_not`: 20,000 lists, with names that look like the list's own text.
- By hand, on real nodes: changes that replace, drop and attach values, signal and rewind, on 0.2.18, then on this, killed, back on 0.2.18 and
  on this again. Every value a Flow points at or an event names reads as it was. Alone 5 times, and in a group of three 3 times,
  one member at a time and then `FINALIZE`.
