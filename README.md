# Tastytrade DXLink stall diagnostic

Standalone reproducer for the silent-stall bug we're seeing on Railway.

## What it does

Connects to Tastytrade DXLink v2 (`wss://tasty-openapi-dxlink-md-ws.dxfeed.com/realtime`)
using `tastytrade==13.1.0`, subscribes to 7 futures front-month contracts
(GC/CL/ES/MES/SI/RTY/NQ), and logs per-symbol tick counts every 15s.

Runs for `TEST_RUN_SECONDS` (default 1800s / 30 min) then exits.

## What we're looking for

On Railway, this exact code stalls at ~3 min. Symbols go silent one group
at a time, no WebSocket disconnect, no exception raised. On my local
Windows machine the same code runs 6+ min completely clean.

If this survives 30 min clean on Render → the bug is Railway-specific.
If it stalls on Render too → cloud IPs are being treated differently by
Tastytrade's infra, and we need a different fix (or a different vendor).

## Deploy

1. Push this dir to a git repo
2. Render → New → Blueprint → point at the repo
3. After the service exists, add two env vars (Render UI → Environment):
   - `TASTYTRADE_CLIENT_SECRET`
   - `TASTYTRADE_REFRESH_TOKEN`
4. Deploy. Watch the logs.

## What healthy logs look like

```
[+   15s] tot=158 /CLU26:XNYM:11(0s) /ESU26:XCME:23(0s) ...
[+   30s] tot=345 /CLU26:XNYM:35(0s) ...
[+   45s] tot=543 ...
```

## What a stall looks like

Any per-symbol age growing past 120s while others stay fresh, or an alarm
line like:

```
[+  180s] tot=1234 /GCQ26:XCEC:98(125s) ... !!!DEAD!!! /GCQ26:XCEC (125s)
```
