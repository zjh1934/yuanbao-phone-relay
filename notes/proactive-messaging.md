# Proactive messaging: what similar projects do (2026-12-01)

User said: read other people's good code before writing ours, maybe we took too narrow a road.
Conclusion after checking:

## The big direction is validated
- SwarmBridge: a GitHub repo AS the message bus (issue = thread, comment = reply, close = ack).
  Pure polling 3~8s, bottleneck is GitHub indexing propagation; 5000 req/h authenticated is enough.
  Same shape as ours.
- cc-connect (10k stars): bridges Agent I/O into IM bots; phone dials OUT via WebSocket / Long Polling,
  no public IP needed. Makes the Agent asynchronous.

## Where we really are narrow: polling only, no doorbell
- SwarmBridge 1.1.0 adds an ntfy doorbell that only says "new message": 3~8s -> ~0.9s.
- ntfy (binwiederhier/ntfy, 35k stars, Apache-2.0, v2.32.0 / 2026-10-18):
  topic IS the address, one curl publishes. Public topic name == password, so only send a SIGNAL,
  never content; content stays in the private repo.
- Android Phone Bridge: phone-initiated outbound WebSocket, backoff reconnect, foreground service,
  Android Keystore AES-GCM credentials, unique request ID + timeout, never replay side effects.
  -> our idempotent id is right; what's missing is the outbound long connection and foreground service.

## Next step without restructuring (needs user's go-ahead, no APK shipped unasked)
1. When I write to the repo, also fire one "ding" to a random ntfy topic; the APP pulls immediately
   on receiving it and stops polling the rest of the time. Saves battery and rate limit.
2. Server->client use SSE, client->server plain POST. WebSocket is for many-events-per-second双向.
   Our images are small base64 text, which fits SSE fine (binary would waste 33%).
3. biubiubiu-style "update by id" only updates a POINTER/status, never overwrites a message,
   so it does not conflict with append-only. Could power a "waiting for you / read" inbox view.

## Still true
Private GitHub repo is the only entrance/exit; messages are append-only; main replies are written by
Yuanbao himself; side calls use fixed protocol values; two-layer keepalive stays on.
