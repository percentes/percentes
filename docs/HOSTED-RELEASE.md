# Running a hosted release

This document is for an engineer who measures a provider's API with the instrument. A route is one provider, one model identifier, one endpoint, one account tier and one request shape. A release is the routes of one committed schedule, published together on one dated page.

A route's measurement publishes as a characterization, with pooled figures, only with twelve counted cells (a cell is a warm-up and five load steps). A route with fewer publishes its cells labelled incomplete, and a release whose routes are all excluded still publishes its pages ([SPEC-HOSTED §9](../SPEC-HOSTED.md#9-required-artifacts-and-the-publication-rule)).

Every hosted run writes the evidence its figures are recomputed from. A release runs from first command to published page through the commands in the table under [A release](#a-release), which gives when each runs.

The protocol those commands carry out is [SPEC-HOSTED.md](../SPEC-HOSTED.md), and [ARCHITECTURE.md](ARCHITECTURE.md#the-release-runner) describes the code behind each command.

## Building the release runner

Two make targets build `percentes-release`, the command that runs a release. The client host is the one machine a release's routes run on.

```
make percentes-release        # bin/percentes-release, the release runner for this host
make percentes-release-linux  # a static linux/amd64 build of it for the client host
```

## Operator rules

These rules keep the value of a confidential limit (a limit whose value only the account console shows, under terms that keep it confidential) out of the published files, and every paid request inside the release's caps.

- Create the [release key](#routes-with-a-confidential-limit) with `percentes-release key create` before the release's first ceiling check (ten requests that choose a route's output token ceiling), which sends the release's first paid request. A route with a confidential limit needs the key for that check.
- Keep the key file private, as the API keys are: copy it to the client host, and leave it out of the repository.
- Never write a confidential limit's value, in any format, into a configuration comment, the operator file (the file that names a run's provider, account tier, client host and record files), a note, a URL or a file name.
- A provider can echo a limit in its rate-limit headers or in the body of its limits page. On a route with a confidential limit, `target.retained_headers` must cover every recorded response header other than `Retry-After` and a request identifier such as `X-Request-Id`, and `target.probe.limits_retained` must be set where the route reads a limits URL.
- Use one live admission ledger (the file in which each request is reserved at its worst-case cost before it is sent) for all release traffic. Do not run an independent copy or restore an older copy of the ledger file. Reconcile any recovery against the complete retained admission history before resuming.
- Keep `cmd/naivesweep` off release accounts during a release's collection window (the dates committed with its schedule). It is a reconnaissance probe outside the instrument and admits nothing to a release's ledger, so a sweep on a paid account spends outside every release cap.

## What every hosted run writes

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
human-readable rendering, from one configuration. Every hosted run
writes the evidence SPEC-HOSTED §9 requires:

- `attempts.jsonl`, one record per scheduled request;
- the raw response frames, in a store outside the source tree;
- the client clock offset, and the endpoint status at start and end;
- the pre-run probe's record;
- a manifest that hashes them all with the configuration, the operator's
  documentation records and the admission ledger's position.

Shape S is the request shape whose requests each carry a synthetic
support ticket. A byte cap is the length in bytes each ticket is cut at,
one value for the release. A cap is spent once a Shape S ceiling check
that ran at that cap reports a prompt above the 1,200-token input bound.

A release cell adds four more records:

- the refresh record: the cell-start run of the command that re-reads
  the account's limits and model documentation pages;
- the balance records of its start and end;
- the ceiling-check records of every route in its host group (the routes
  of a release that serve one model with one request shape) and, for
  Shape S, each other route's record given to `run` that spent a byte
  cap;
- its dispatch series: dispatches per UTC second, in which a write
  the write limit refused counts as a dispatch with no byte sent.

Once no cell is left, the route's process writes the route's
window-close record, `window-close.json`: the limits and model
documentation read once more and compared with the last counted cell. A
stopped route's process writes it when it next runs.

The report pair is rendered from the manifest, `attempts.jsonl` and the
configuration alone. Each cell's published files are one compressed
archive on a GitHub release of this repository, named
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

The routes of a release run as separate processes on one client host,
each at its own offset inside the slot: 0, 40, 80 minutes and so on, one
per route, with the routes of one account group (the routes recorded
against one provider account or deployment) at least 80 minutes apart
both ways round the 240-minute slot.

| Setting | Value |
|---|---|
| Ladder | five steps at 0.25, 0.5, 0.75, 0.9 and 1.0 of the route's binding rate, paced arrivals (requests at equal intervals), 240 s each, with a 90 s drain after every step in which nothing is sent, after a 60 s warm-up; a segment of T seconds at rate r sends floor(r·T) requests, r × T rounded down |
| Cell | one run of the ladder: 28 minutes 30 seconds where all five steps run; a cell that starts more than 15 minutes after its slot plus the route's offset, or whose ladder would start more than 15 minutes after that time, is missed |
| Frame | twelve cells per route: six UTC start slots (00:00, 04:00, 08:00, 12:00, 16:00 and 20:00), each run once on a weekday and once on a weekend day, inside a committed window of at most 14 days; a cell's first attempt is never on the last date of its day type in the window |
| Deadline and hard timeout | 30 s from intended dispatch splits completions into in time and late; 90 s from actual dispatch censors a request with no terminal event |
| Writes | a request more than 50 ms past its intended send time is not sent and counts as unsent, failing G2 (the check that the client machine was not the bottleneck) at its step; in each evaluation window of W seconds of the route's limits, at most the lesser of the top step's rate times (W + 0.1) seconds, rounded up, and the requests the limits admit in W, at their recorded values and as read at the cell's start, are written, and for a limit marked `output_at_generation`, in each window of W + 90 seconds, at most the lesser of the top step's rate times (W + 90.1) seconds, rounded up, and that limit's allowance for W; the test is made as each request's first byte goes to the socket, a request counts in a window until the window's length plus 50 ms after its last byte, and a request the windows do not admit waits up to 50 ms from that first attempt; a request still not admitted is refused: it is not written, its record carries `write_denied`, the ledger does not settle it as sent, and it fails G2 at its step. A warm-up request left unsent or refused fails G2 at the first step. A request's write time is when the socket accepted its last byte |
| Request shape | Shape S: one frozen body per route with a synthetic support ticket per request, under a 1,200-token input bound and a 512- or 1,024-token output ceiling; Shape R, a probe of request-count limits: a frozen one-line instruction per request, under a 128-token input bound and a 16-token output ceiling, with a 256-token fallback where the route declares one |
| Binding rate | the highest rate, rounded down to 0.001 requests per second, at which nominal demand is at most every recorded rate, token, concurrency and spend-window limit in each evaluation window the provider documents, a limit marked `output_at_generation` (one the provider may count a request against until the request ends) over the window plus 0.1 s plus the 90 s hard timeout, on the assumption that the provider stops counting a request when the client gives up on it, and every daily limit over each of the provider's reset days (the period between two of its daily-quota resets), as a reservation of every attempt that can touch the day; the account's monthly cap and the route's liability cap must cover twelve cells, two re-runs and 100 probe requests, the auto-reload threshold the costliest cell, and the routes of one account group carry liability caps whose sum is at most the group's recorded spend limit; the limit or cap that sets it is the route's binding limit; a confidential limit never sets it, and a route whose confidential limit fails at the binding rate is excluded |
| Before each cell | the route's refresh command rewrites the limits and model documentation records with the lines it reads from the provider's pages for the route's tier and model (SPEC-HOSTED §2) and prints the limit values it read, each page's whole text staying beside the records, and its balance command reads the account's balance; a cell is blocked before any request where the clock-sync command gives no offset reading, its records were not rewritten, its balance is below the cell's reservation, the balance command fails or prints anything other than the one JSON object SPEC-HOSTED §3 defines, or the balance is unavailable and the route records no `balance_unavailable` ruling, and a route whose limits as read, at its newest recorded price, no longer admit one of its step rates, under the [ceiling rule](#routes-with-a-confidential-limit), stops; a limit the command could not read keeps its recorded value |
| After the last cell | the refresh command runs once more; its record is the route's window-close record, compared with the last counted cell and printed on the route's page |
| Model identifier | each response's reported model is compared with the expected one (the requested identifier, or the one `target.reported_model` records from the model documentation); a cell with any other is labelled `model_mismatch`, kept out of the frame and re-run, and the route's page lists it with the expected identifier, every identifier reported and how many requests reported another |
| Retries | none; `Retry-After` is never honoured, and a release configuration must record it under `target.response_headers` |
| Retention | the frame store keeps the model's answers, unpublished, for 12 months, and only where the route's recorded terms permit it (`target.retention`); otherwise it counts their bytes and keeps none |

Every finished cell writes a labelled manifest and report pair, except
a stopped cell whose evidence is not all written, which keeps its run
record; a cell that does not count is kept as a record outside the route's frame.

The freeze is the commit, made before the collection window opens, that
fixes the schedule; it comes after the ceiling checks and includes their
records.

| Command | When | What it does |
|---|---|---|
| `key create`, `key sum` | before the window, before `ledger create` | writes the release key to a new file only its owner can read; prints each named file's keyed hash |
| `ledger create` | before the window | starts the admission ledger the routes share, with the liability caps of each route and of the release |
| `ledger price` | before the window | records a route's list prices at the token bounds of its cells and of its ceiling check |
| `ceiling-check` | before the window, the checks of one account group one at a time | sends a route's ten-request ceiling check and writes its record |
| `public-config` | before the freeze, after the ceiling checks | writes a route's configuration as published, each confidential limit's value replaced by `"[retained]"` |
| `schedule` | before the window, after the ceiling checks | writes the committed schedule of every route from one master seed and the window's dates, and freezes each route's configuration, binding rate and binding limit |
| `run` | from the first scheduled slot, one process per route | runs the route's cells over the window and writes each cell's evidence, manifest and report pair |
| `dispatch` | after the window | sums every cell's dispatch series into the host's dispatches per second |
| `pages` | after the window | writes the index page and each route's page from the cells' records and each route's window-close record |
| `pack` | after every route's window-close record and the last `pages` run, before the notices | writes a route's evidence pack, the archive its notice carries |
| `publish-check` | before publication | passes only once the release publication record, which holds each provider's notice and response, is complete and agrees with the cells, the evidence packs, the window-close records and the pages |
| `rehearse` | before the freeze, on the client host | the acceptance run against five mock routes the command serves on loopback; writes `rehearsal.json`, which says whether the rehearsal is green |
| `percentes --replay`, `percentes --check-release` | any time after a cell | render a cell's report pair again and compare it byte for byte; refuse a cell whose files, the unpublished frame store among them, are missing or differ from their recorded hashes |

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
rates against its recorded limits, in the Binding rate row above), the
refresh records and the ceiling-check snapshots. The configuration and
the verdict name such a limit by its dimension, its source and the keyed hash of its
retained copy.

A keyed hash here is an HMAC-SHA256 (a hash-based message authentication
code built on SHA-256) under the release key: 32 random bytes that
`percentes-release key create` writes once, before the release's first
ceiling check, to a file only its owner can read. Nobody without the key
can check a guess against a keyed hash. [Operator rules](#operator-rules)
gives what the operator must do on such a route.

On such a route the probe and ceiling-check records also carry each
non-200 response body as its keyed hash, and those records and the
attempts file carry each in-band error object as a stand-in with its
keyed hash. The texts stay in the retained store.

Each cell's manifest names the frame store, the operator file and its
records by keyed hash, with no byte count, and the route's window-close
record names the operator file and its records the same way; the
manifest names its other files by SHA-256 hash and size.
