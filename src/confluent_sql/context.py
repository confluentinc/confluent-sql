"""A Go-style `Context`: the wall-clock deadline of the operation a request is part of.

A timed wait (`poll_until`) creates one with its deadline and hands it to each attempt. The attempt
passes it down, explicitly, as `ctx=` to the request it makes, and `ServiceClient.request` caps that
request's httpx timeouts at the time left, so a single slow request cannot run past the wait's
deadline. Like Go's `context.Context` it is derived (`with_timeout`) and only ever tightens: a child
can end sooner than its parent, never later.

Unlike Go's it carries no cancellation and no arbitrary values: only the deadline and one flag,
`interactive_reauth`, which a request made where blocking on a browser login would be wrong (a
cursor's close(), say) clears with `without_interactive_reauth()`. Like the deadline, it only
tightens: a child keeps its parent's refusal.
"""

from __future__ import annotations

import time
from dataclasses import dataclass


@dataclass(frozen=True, slots=True, repr=False)
class Context:
    """An immutable carrier of an optional wall-clock deadline (a `time.monotonic()` instant),
    and of whether a request under it may block on an interactive OAuth reauthentication.

    Frozen, so the shared `BACKGROUND` singleton cannot be mutated by a caller."""

    deadline: float | None = None

    interactive_reauth: bool = True
    """Whether a request may block on a browser login when its OAuth session can no longer be
    refreshed, under the connection's `reauth="auto"`. False makes it raise
    `ReauthenticationRequired` instead, as `reauth="raise"` would."""

    @classmethod
    def background(cls) -> Context:
        """The root context: no deadline."""
        return BACKGROUND

    def with_timeout(self, secs: float) -> Context:
        """A child that ends `secs` from now, or when this one does if that is sooner."""
        deadline = time.monotonic() + secs
        if self.deadline is not None:
            deadline = min(deadline, self.deadline)
        return Context(deadline, self.interactive_reauth)

    def without_interactive_reauth(self) -> Context:
        """A child with the same deadline whose requests never block on a browser login."""
        return Context(self.deadline, interactive_reauth=False)

    def remaining_secs(self) -> float | None:
        """Seconds until the deadline (zero once it has passed, never negative), or None if there
        is no deadline."""
        return None if self.deadline is None else max(0.0, self.deadline - time.monotonic())

    def __repr__(self) -> str:
        remaining = self.remaining_secs()
        flag = "" if self.interactive_reauth else ", no interactive reauth"
        if remaining is None:
            return f"Context(background{flag})"
        return f"Context(remaining={remaining:.3f}s{flag})"


BACKGROUND = Context()
"""The root `Context`, with no deadline; what an operation outside any timed wait runs under."""
