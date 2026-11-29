# Release 1, attempt 1 (28 November 2026)

This folder keeps the first attempt to freeze release 1, the commit of its configurations, limits and schedule before collection (SPEC-HOSTED.md, "Read this first"). The release's schedule reads none of the records here; its own records are in [`../release1/`](../release1/).

The attempt, on 28 November 2026, stopped after its ceiling checks (ten requests each, which choose a route's output token limit), before any commit. The folder holds its ledger (the record of prices and of every check it admitted, 24 lines) and its seven ceiling-check records, with the five route configurations as they stood and the eleven limit snapshots they cite.

Both Azure routes requested the deployment `gpt-6.1-sol`, and the responses reported `gpt-6.1-sol-2026-09-29`. Each Azure record carries the finding that the reported model differs from the requested one, and the configurations recorded no documentation naming the two as one build, so under SPEC-HOSTED §2 ("Reported identifier") neither route was characterized. Gemini's first check, with a byte cap of 2,800 (the size limit on its generated support tickets), reported prompts above the 1,200-token input bound, which spends that cap. Baseten's checks passed at 2,800 and at 2,400, and Gemini's at 2,400. Anthropic's check passed.

Release 1 was frozen on 29 November with a new ledger, on which all five routes were checked again, the three support-ticket routes at a byte cap of 2,400. `schedule` refuses a check record admitted on another ledger. The Azure routes now request a second deployment of the same model version, named `gpt-6.1-sol-2026-09-29`; its responses report that identifier.

The 70 requests here went to the release's accounts on 28 November and are outside its ledger and its cost figures.
