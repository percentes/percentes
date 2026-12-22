# Running a hosted release

This document is for an engineer who measures a provider's API with the instrument. A route is one provider, one model identifier, one endpoint, one account tier and one request shape. A release is the routes of one committed schedule, published together on one dated page.

A route's measurement publishes as a characterization, with pooled figures, only with twelve counted cells (a cell is a warm-up and five load steps). A route with fewer publishes its cells labelled incomplete, and a release whose routes are all excluded still publishes its pages ([SPEC-HOSTED §9](../SPEC-HOSTED.md#9-required-artifacts-and-the-publication-rule)).

[What a hosted run writes](#what-a-hosted-run-writes) lists the evidence a hosted run's figures are recomputed from. A release runs from first command to published page through the commands in the table under [A release](#a-release), which gives when each runs.

The protocol those commands carry out is [SPEC-HOSTED.md](../SPEC-HOSTED.md), and [ARCHITECTURE.md](ARCHITECTURE.md#the-release-runner) describes the code behind each command.

## Building the release runner

Two make targets build `percentes-release`, the command that runs a release. The client host is the one machine a release's routes run on.

```
make percentes-release        # bin/percentes-release, the release runner for this host
make percentes-release-linux  # a static linux/amd64 build of it for the client host
```

## Operator rules

These rules keep every paid request inside the release's caps, and the value of a confidential limit (a limit whose value only the account console shows, under terms that keep it confidential) out of the published files unless the provider itself sends it in a field the route publishes. A number the provider puts in the `type` string of an error object inside a stream, or of one in the body of a non-200 response to a warm-up or load request, can appear in the published files, as can one in the `Retry-After` header or in a request-identifier header the route records and does not retain ([SPEC-HOSTED §9](../SPEC-HOSTED.md#9-required-artifacts-and-the-publication-rule)).

- Create the [release key](#routes-with-a-confidential-limit) with `percentes-release key create` before the release's first ceiling check (ten requests to one route; [its rules](ARCHITECTURE.md#the-ceiling-check) choose one output token ceiling for the routes serving one model with one request shape), which sends the release's first paid request. A route with a confidential limit needs the key for that check.
- Keep the key file private, as the API keys are: copy it to the client host, and leave it out of the repository.
- Never write a confidential limit's value, in any format, into any text you write other than that limit's `value` field. Such text includes a comment, another field or a YAML anchor name in the configuration, the arguments of the refresh command (`deploy/release/pct-refresh.py`), a window-close record you edit by hand, the operator file (the file that names a run's provider, account tier, client host and record files), a note, a URL and a file name.
- A provider can echo a limit in its rate-limit headers or in the body of its limits page. On a route with a confidential limit, `target.retained_headers` must cover every recorded response header other than `Retry-After` and a request identifier such as `X-Request-Id` where `target.response_headers` lists them by exact name, without a trailing `*`, and `target.probe.limits_retained` must be set where the route reads a limits URL.
- On a route whose provider's terms restrict republishing response metadata such as request identifiers, record the request-identifier header in `target.response_headers` and name it in `target.retained_headers`: `attempts.jsonl` and the probe and ceiling-check records then carry a stand-in for its value. The value is kept unpublished: in the frame store, the store of raw response frames, for a cell's warm-up and load requests, and in `probe-retained.json` for a probe or ceiling check. `run` writes a cell probe's file beside the cell's frame store, and `ceiling-check` writes its own under the directory its `--frames` flag names, a flag it then requires ([SPEC-HOSTED §2](../SPEC-HOSTED.md#2-endpoint-model-and-client-host), terms review). A probe or check that withheld no value writes no such file. A cell that was interrupted, or stopped with its evidence not all written, can be left with no file that keeps the value, as can a ceiling check whose record or `probe-retained.json` failed to write.
- A later start of `run` that labels an interrupted cell with no `attempts.jsonl` removes the cell's directory under `--frames` where its frame store, `frames.jsonl`, is empty or absent, and writes a new one at the same path without the files there that keep withheld values: `probe-retained.json` and, on a route with a confidential limit, the retained `refresh.json` and `operator-error.txt`. The directory is named by the cell's start time as `YYYYMMDDTHHMMSS.nnnnnnnnnZ` (the UTC date and time to the nanosecond), which the cell's `cell.json`, the runner's working record, holds as `start_utc`. Before starting `run` again after it ended or failed part-way through a cell, copy that directory to a place outside the repository and `--out`, readable by its owner only. Once the cell is labelled, put back each of those files that the new directory lacks.
- Before publication, check that each probe and ceiling-check record that withheld a value has its `probe-retained.json`. No command reads that file, and none restores a lost one. With OUT each directory given as `--out`, `grep -l -E '"\[retained\]"|"retained": true|"error_hmac_sha256"' OUT/*/*/probe.json` lists every record that withheld a value. It also lists a record whose only match is a string the provider sent that is exactly `[retained]` or `error_hmac_sha256`; such a record has no `probe-retained.json`. A ceiling check's file is in `ceiling-<UTC time>/<route>-<ceiling>/` under `--frames`, as its record is under `--out`, and a cell probe's is beside the frame store its manifest's `frames` field names.
- Use one live admission ledger (the file in which each request is reserved at its worst-case cost before it is sent) for all release traffic. Do not run an independent copy or restore an older copy of the ledger file.
- Where `ceiling-check` without `--recover` reports that its record is not written, look under `--out` first for a `probe.json` of this ledger whose `ledger_seq` is the ledger line the error names. A record is of this ledger where its `ledger_sha256` is the hash that `head -n 1 LEDGER | sha256sum` prints, with LEDGER the ledger file. `--out` can hold an earlier ledger's records, whose line numbers repeat. A write that fails after the file is in place leaves the whole record there. Where there is none, save the copy the check printed on standard error, which carries no withheld value, and install it with `ceiling-check --recover --record <file>`, before any `--recover` without `--record`. Where the error also says `the record is not on standard error either`, the copy's write or sync failed. Install a copy that is still a complete JSON object the same way. With no complete copy, `--recover` without `--record` writes an interrupted record only where the check's admission is unsettled. A settled admission with no record stays without one, and the route's next `ceiling-check` and `schedule` both refuse the ledger.
- `ceiling-check --recover` without `--record`, run with the flags the check was sent with, sends nothing and settles each unsettled ceiling check of the route: it replaces the check's reservation in the ledger with a count of requests sent. A check that left its record under `--out` is settled at the requests that record shows reaching a connection. For one that left none, `--recover` writes an interrupted record, which lists no request, and then settles the check's whole reservation.
- Where `--recover` exits 1 or its process ends after writing an interrupted record and before settling, the next `--recover` settles the check at no requests, though the check may have sent some. Before running it again, find each `probe.json` of this ledger and of the route being recovered (its `route` field) under `--out` whose `interrupted` field begins `the check's process ended before it wrote its record`, and take its `ledger_seq` as N. If `grep -c '"admit":N,' LEDGER` prints 0, the check is unsettled: move that record's directory out of `--out`, and the next `--recover` settles the whole reservation. If it prints 1, the check is settled and no later `--recover` changes its count. If it prints an error, the ledger was not read: move nothing.
- Keep `cmd/naivesweep` off release accounts during a release's collection window (the dates committed with its schedule). It is a reconnaissance probe outside the instrument and admits nothing to a release's ledger, so a sweep on a paid account spends outside every release cap.

## What a hosted run writes

A hosted target (`target.hosted: true`) is a provider's managed
endpoint. SPEC-HOSTED.md pins what a hosted run sends and records. Two
configuration profiles carry those pins. The `release` profile carries
the adopted protocol and is the path to published hosted figures. The
`pilot` profile carries the numbers of
[SPEC-HOSTED-AMENDMENT-DRAFT.md](../SPEC-HOSTED-AMENDMENT-DRAFT.md), a
draft amendment that is not adopted.

Each profile refuses a value outside its pins. Hosted runs go through
`percentes-pilot` or `percentes-release`, which reserve every request in
the admission ledger before it is sent; `percentes` and
`percentes-campaign` refuse a hosted target. A run's report pair is
`report.json`, the machine-readable report, and `report.txt`, its
human-readable rendering, from one configuration. A hosted run writes
the evidence SPEC-HOSTED §9 requires:

- `attempts.jsonl`, one record per scheduled request;
- the raw response frames, in a store outside the source tree; where the
  route's recorded terms do not permit keeping the model's answers, the
  store keeps the byte count of each 200 response body in place of its
  frames;
- the client clock offset, and the endpoint status at start and end;
- the pre-run probe's record;
- a manifest that hashes them all with the configuration, the operator's
  documentation records and the admission ledger's position.

A pilot window (one endpoint's warm-up and measured requests in a pilot
session) refused admission, or not started because the session had
stopped, writes none of these. One blocked at its pre-run probe, or
stopped after the probe and before its load started, keeps only its
endpoint status at start, clock offset and probe record. One whose frame
store fails to write keeps no copy of the operator's documentation
records with the frames and goes on to its attempts file and manifest. A
manifest it writes then names no frame store, and the session ends with
exit 1.

Shape S is the request shape whose requests each carry a synthetic
support ticket. A byte cap is the length in bytes each ticket is cut at,
one value for the release. A cap is spent once a Shape S ceiling check
at that cap, with the outcome `ran` under
[The ceiling check](ARCHITECTURE.md#the-ceiling-check), reports a
prompt above the 1,200-token input bound.

A release cell adds four more records:

- the refresh record: the cell-start run of the command that re-reads
  the account's limits and model documentation pages;
- the balance records of its start and end;
- the ceiling-check records of every route in its host group (the routes
  of a release that serve one model with one request shape) and, for
  Shape S, each other route's record given to `run` that spent a byte
  cap;
- its dispatch series: dispatches per UTC second, in which a write
  refused by the client's own write limit (its cap on request writes in
  each window of the route's limits,
  [SPEC-HOSTED §3](../SPEC-HOSTED.md#3-load-profile-pinned)) counts as a
  dispatch with no byte sent.

Connections opened ahead are Transport Layer Security (TLS) connections
that the client opens before a request needs one, on a route whose
configuration sets `load.connections_ahead`
([SPEC-HOSTED §3](../SPEC-HOSTED.md#3-load-profile-pinned)). On such a
route the manifest of a cell whose ladder ran carries a
`connections_ahead` block: the set-ups (each a dial and its TLS
handshake) started and failed (`started`, `failed`), the held
connections the client discarded on the server's close, a byte or an
error (`server_closed`), those replaced at 30 s (`aged`), those a
request took (`taken`) and those the client closed because its read of
them did not end within the 5 ms a request waited for it (`unanswered`),
whether a fault in the client stopped them (`stopped`), and the time and
error text of the first 32 failed set-ups (`failures`). The manifest of
a cell labelled `interrupted` carries no such block.

A release cell whose manifest records `ladder_started` false has an
empty `attempts.jsonl`, as does a missed or interrupted cell that `run`
labels. A stopped cell whose evidence was not all written, and a missed
or interrupted cell that `run` has not labelled, can lack the file. A
cell whose process ended, or whose evidence failed to write, between the
writes of its `attempts.jsonl` and its manifest keeps the file as
written. `run` does not label such a cell. Any of these cells can lack
its probe, refresh and end records. An interrupted cell that `run`
labels at a later start has its end status and balance read at that
start.

A failed write of `status-end.json` leaves the end status out of a run's
manifest whatever its outcome, as a failed write of `balance-end.json`
leaves out a release cell's end balance. `percentes --check-release` and
`pages` check an end record only where the manifest names it, so a
counted cell can pass both without its end records. `run` prints nothing
when either write fails. Before `pages`, count each manifest's end
records, with OUT the directory given to `run` as `--out`:

```
grep -c -E '^  "(status|balance)_end":' OUT/*/*/manifest.json
```

A count below 2 marks a manifest that lacks an end record. A missed cell
that never began has no end record and counts 0. No flag of `pages`,
`pack` or `publish-check` leaves out a counted cell that lacks one.

Once no cell is left, the route's process writes the route's
window-close record, `window-close.json`: the limits and model
documentation read once more and compared with the last counted cell,
where there is one. Where that read fails, `run` writes no record and
exits 1, or 5 on SIGTERM, and its next start tries again. A stopped
route's process writes the record when it next runs with no cell left.
While a stopped cell, or an operator abort (SIGINT or SIGHUP) before or
during a cell, lacks its [acknowledgement
file](ARCHITECTURE.md#cell-outcomes-holds-and-the-window-close) under
`--ack-dir`, `run` exits 3 at each start, before any cell or the record.
`run` records an abort in a marker, `<route>/abort-<UTC time>.json`
under `--out`. Where the abort came during a cell or the wait for one
and no write of that marker succeeds, `run` exits 3, printing
`<route>: abort marker not written:` and the error. The abort then needs
no acknowledgement file of its own: a later start exits 3 only for a
stopped cell, whatever stopped it. An abort that comes before the window
close with no cell left exits 3 with no marker and needs no
acknowledgement file.

A release cell's report pair is rendered from its manifest,
`attempts.jsonl` and the configuration alone; a pilot window's manifest
names no report pair. The published files of each cell with a manifest
are one compressed archive on a GitHub release of this repository, named
`<route>-<cell>.tar.gz`. For example, `azure-weekend-08-a2.tar.gz` is
the second attempt at a weekend 08:00 UTC cell. Given the release's
download address with `--cell-files`, `percentes-release pages` writes
each archive's address into its cell's section of the route page.

## A release

`percentes-release` runs a public descriptive release under
[SPEC-HOSTED.md](../SPEC-HOSTED.md). Each route has one configuration
file. It carries the complete request URL, the whole request body as
literal JSON frozen by hash, the header the key travels in, and every
limit recorded for the account with its source. Each limit carries one
of two markings:

| Marking | Applies where | What publishes |
|---|---|---|
| `public` | a public documentation page gives the value | the value, in full |
| `confidential` | only the account console shows the value, under terms that keep it confidential | the limit's dimension, its source and the keyed hash of its retained copy, as [Routes with a confidential limit](#routes-with-a-confidential-limit) describes |

[SPEC-HOSTED §3](../SPEC-HOSTED.md#3-load-profile-pinned),
[§4](../SPEC-HOSTED.md#4-temporal-sampling-frame),
[§5](../SPEC-HOSTED.md#5-outcome-model-and-the-treatment-of-429) and
[§9](../SPEC-HOSTED.md#9-required-artifacts-and-the-publication-rule)
give these settings in full:

| Setting | Value |
|---|---|
| Binding rate | the highest rate, rounded down to 0.001 requests per second, at which the route's worst-case demand stays within every limit recorded for the account other than a confidential one, and within the route's liability cap (the most the route may commit to spend); against the account's monthly spend limit and the liability cap, the demand counted is twelve cells and two re-runs, plus 100 probe requests, all at the output ceiling the ceiling check chose, and against a prepaid account's auto-reload threshold (the balance at which the provider reloads it), the costliest cell. Where the provider documents a dimension with no value published or shown in the console, the operator either caps the rate at 0.5 requests per second or excludes the route, by a dated ruling made before the freeze (the commit that fixes the schedule); a cap's ruling is recorded in `target.unpublished_limits`. The limit or cap that sets the rate is the route's binding limit; a confidential limit is tested at that rate under [Routes with a confidential limit](#routes-with-a-confidential-limit). `schedule` refuses an account group (the routes recorded against one provider account or deployment) whose routes record different monthly spend limits, or whose liability caps sum above the lowest monthly spend limit they record |
| Ladder | five steps at 0.25, 0.5, 0.75, 0.9 and 1.0 of the route's binding rate (each rounded down to 0.001 requests per second), 240 s each, requests at equal intervals, every step followed by 90 s with no request scheduled |
| Cell | a 60 s warm-up, then one run of the ladder, together 28 minutes 30 seconds where all five steps run |
| Frame | twelve cells per route: six UTC start slots (00:00, 04:00, 08:00, 12:00, 16:00 and 20:00), each run once on a weekday and once on a weekend day, the weekend cells on at least one Saturday and one Sunday, inside a committed window of at most 14 days. Of a route's cells whose first attempts do not count, the first two in start order run again on the next date of their day type. No cell's first attempt takes the last date of its day type, so the window needs at least two weekdays, and a Saturday and a Sunday among its weekend dates other than the last. Each route starts its cells at its own offset inside the 4-hour slot (0, 40, 80 minutes and so on), with routes of one account group at least 80 minutes apart both ways round the slot. `schedule` refuses a route list whose last offset plus 15 minutes and a cell's length exceeds the slot. A cell that starts, or whose warm-up would start, more than 15 minutes after its slot plus that offset is missed |
| Deadline and hard timeout | 30 s from intended dispatch splits completions into in time and late; 90 s from actual dispatch censors a request with no terminal event |
| Request shape | Shape S: a synthetic support ticket under a 1,200-token input bound and a 512- or 1,024-token output ceiling; Shape R: a one-line instruction under a 128-token input bound and a 16-token output ceiling, with a 256-token fallback where the route declares one |
| Retries | none; `Retry-After` is never honoured, and a release configuration must record it under `target.response_headers` |
| Retention | the frame store keeps the model's answers, unpublished, for 12 months, and only where the route's recorded terms permit it (`target.retention`); otherwise it counts their bytes and keeps none |
| Connections opened ahead | up to four held at a time where the route sets `load.connections_ahead` to 4, through a cell's warm-up, steps and drains, each with no request written on it; a request that needs a new connection takes one; each is replaced when a request takes it, when the server closes it and after 30 s; the probe and the ceiling check dial their own; otherwise none |

A route may also set `target.ip_family` to 4 or 6; it then dials IPv4
(Internet Protocol version 4) or IPv6 (Internet Protocol version 6)
addresses alone, for its probe and ceiling check as well as its cells.

Against a daily limit, the demand is counted on each reset day, a
calendar day in the time zone the limit records (`reset_zone`). Each
first attempt whose span touches the day counts as one cell plus one
probe request, as do up to two re-runs that touch it; an attempt's span
runs from 15 minutes before its scheduled start to 15 minutes and one
cell's length after it. The runner adds the ceiling-check requests of
the scheduled routes on the route's account group: all ten that each
check reserves, on the day the ledger admitted the check, at the route's
own input bound and the highest output ceiling its own shape permits.
SPEC-HOSTED §3 counts each request sent, on the day it was sent; [the
ceiling rule](ARCHITECTURE.md#the-ceiling-rule) gives where the two
counts differ.

The freeze is the commit, made before the collection window opens, that
fixes the schedule; it comes after the ceiling checks and includes their
records.

| Command | When | What it does |
|---|---|---|
| `key create`, `key sum` | before the window, before `ledger create` | writes the release key to a new file only its owner can read; prints each named file's keyed hash |
| `ledger create` | before the window | starts the admission ledger the routes share, with the liability caps of each route and of the release |
| `ledger price` | before the window | records a route's list prices at the token bounds of its cells and of its ceiling check |
| `ceiling-check` | before the window, one at a time within an account group | sends a route's ten-request ceiling check and writes its record |
| `public-config` | before the freeze, after the ceiling checks | writes a route's configuration as published, each confidential limit's value replaced by `"[retained]"` |
| `schedule` | before the window, after the ceiling checks | writes the committed schedule of every route from one master seed and the window's dates, and freezes each route's configuration, binding rate and binding limit |
| `run` | from the first scheduled slot, one process per route the ceiling checks do not exclude | runs the route's cells over the window and writes each cell's evidence, manifest and report pair; a stopped cell whose evidence was not all written, and a missed or interrupted cell whose label was not written, keep their cell records (`cell.json`, the runner's working record) and no manifest, beside any evidence already written |
| `dispatch` | after the window | sums every cell's dispatch series into the host's dispatches per second; exits 1 where no cell wrote one, as in a release whose routes are all excluded |
| `pages` | after the window | writes the index page and each route's page from the release's files, among them each route's window-close record where one exists; a route with only missed or interrupted attempts that have no manifest gets no page, and the command exits 1 where no route has a page |
| `pack` | after the last `pages` run and, for a route with a cell manifest, its window-close record; before the notices | writes a route's evidence pack, the archive its notice carries, which also holds, for a route with no cell manifest, the ceiling-check record copies `pages` makes for it; a route with no page gets a pack that lists no files, and `pack` exits 1 where no route has a page |
| `publish-check` | before publication | passes only once the release publication record, which holds each route's notice and its responses (an empty list where none arrived), is complete and agrees with the cells, the evidence packs, the window-close records and the pages, and each notice's factual-accuracy window has closed: the close date the record gives is at least four working days after the notice's date (weekdays other than the non-working days the record lists), and that UTC day has ended |
| `rehearse` | before the freeze, on the client host | the acceptance run against five mock routes the command serves on loopback; writes `rehearsal.json`, which says whether the rehearsal is green; at full length (`--scale 1`, the default), that file is the acceptance run's evidence, committed at the freeze |
| `percentes --replay`, `percentes --check-release` | any time after a cell's manifest is written | `--replay` renders a cell's report pair again and compares each file's hash with the one its manifest records; `--check-release` refuses a cell any of whose files in [the completeness check's list](ARCHITECTURE.md#replay-and-the-completeness-check), the unpublished frame store among them, is missing or differs from its recorded hash |

Each is a `percentes-release` subcommand unless it names another binary.
[ARCHITECTURE.md](ARCHITECTURE.md#the-release-runner) gives each
subcommand's exit codes and what the commands refuse, and [The
rehearsal](ARCHITECTURE.md#the-rehearsal) what a green rehearsal checks.

The package documentation gives each subcommand's usage:

```
go doc ./cmd/percentes-release
```

### Routes with a confidential limit

A confidential limit's value is absent from the configuration as
published, the verdict of the ceiling rule (the tests of the route's
rates against its recorded limits and liability cap,
[SPEC-HOSTED §3](../SPEC-HOSTED.md#3-load-profile-pinned)), the
refresh records and the ceiling-check snapshots. The configuration and
the verdict name such a limit by its dimension, its source and the keyed hash of its
retained copy.

SPEC-HOSTED §3 excludes a route whose confidential limit fails at the
binding rate, its page naming the limit by dimension, source and keyed
hash. `run` refuses to start a route whose recorded value of that limit
does not admit one of its step rates: it names on standard error, by its
dimension alone, the first limit in `target.limits` that refuses that
step, and writes no file. `pages` then lists the route as excluded where
its host group's ceiling-check records exclude it, and otherwise among
the scheduled routes that ran no cell, with the ceiling choice as the
reason. Neither the page nor the index names the limit, though §3
requires the page to. `publish-check` refuses a page that differs from
the one `pages` writes.

A keyed hash here is an HMAC-SHA256 (a hash-based message authentication
code built on SHA-256) under the release key: 32 random bytes that
`percentes-release key create` writes once, before the release's first
ceiling check, to a file only its owner can read. Nobody without the key
can check a guess against a keyed hash. [Operator rules](#operator-rules)
gives what the operator must do on such a route.

On such a route the probe and ceiling-check records also carry each
non-200 response body as its keyed hash, and those records and the
attempts file carry each in-band error object as a stand-in with its
keyed hash. The frame store and `probe-retained.json` keep the texts;
[Operator rules](#operator-rules) gives the cases where neither does.

On such a route `attempts.jsonl` also leaves out each response's error
code and status string, so a route page prints neither beside a 429,
though SPEC-HOSTED §5 has it print both. The frame store keeps them. A
route page gives a 429 the documented meaning of a `target.error_docs`
entry at status 429 whose `type` is the error code or error type
`attempts.jsonl` records. On such a route a 429 whose code alone matches
an entry therefore publishes as an unclassified 429. On every route a
429 that matches a `target.billing_refusals` entry, a response the
provider documents as a spend-limit or exhausted-balance refusal, counts
on the route page's `billing_refusal` line for its step and takes no
documented meaning or unclassified label.

Each cell's manifest names the frame store, the operator file and its
records by keyed hash, with no byte count, and the route's window-close
record names the operator file and its records the same way; the
manifest names its other files by SHA-256 hash and size.
