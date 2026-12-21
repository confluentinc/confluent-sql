"""Unit tests for `Context`: a Go-style carrier of a wall-clock deadline, passed down explicitly."""

import dataclasses

import pytest

from confluent_sql import context as context_module
from confluent_sql.context import BACKGROUND, Context


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now


@pytest.fixture()
def clock(mocker) -> _Clock:
    fake = _Clock()
    mocker.patch.object(context_module.time, "monotonic", fake.monotonic)
    return fake


class TestContext:
    def test_background_has_no_deadline(self):
        assert BACKGROUND.remaining_secs() is None
        assert Context.background() is BACKGROUND

    def test_with_timeout_sets_a_deadline_that_counts_down(self, clock):
        ctx = BACKGROUND.with_timeout(10.0)

        assert ctx.remaining_secs() == 10.0
        clock.now += 4.0
        assert ctx.remaining_secs() == 6.0

    @pytest.mark.parametrize("elapsed", [1.0, 3.0], ids=["at-deadline", "past-deadline"])
    def test_remaining_stops_at_zero_once_expired(self, clock, elapsed):
        ctx = BACKGROUND.with_timeout(1.0)
        clock.now += elapsed

        assert ctx.remaining_secs() == 0.0

    def test_a_negative_timeout_is_already_expired(self, clock):
        assert BACKGROUND.with_timeout(-5.0).remaining_secs() == 0.0

    def test_is_immutable_so_background_cannot_be_mutated(self):
        with pytest.raises(dataclasses.FrozenInstanceError):
            BACKGROUND.deadline = 1.0  # type: ignore[misc]
        with pytest.raises(dataclasses.FrozenInstanceError):
            BACKGROUND.with_timeout(1.0).deadline = None  # type: ignore[misc]
        assert BACKGROUND.remaining_secs() is None

    @pytest.mark.parametrize(
        ("parent_secs", "child_secs", "expected"),
        [(10.0, 3.0, 3.0), (2.0, 50.0, 2.0)],
        ids=["child-tighter", "parent-tighter"],
    )
    def test_a_child_can_only_tighten_its_parents_deadline(
        self, clock, parent_secs, child_secs, expected
    ):
        child = BACKGROUND.with_timeout(parent_secs).with_timeout(child_secs)

        assert child.remaining_secs() == expected

    def test_with_timeout_leaves_the_parent_untouched(self, clock):
        parent = BACKGROUND.with_timeout(10.0)
        parent.with_timeout(1.0)

        assert parent.remaining_secs() == 10.0

    def test_interactive_reauth_is_allowed_by_default(self):
        assert BACKGROUND.interactive_reauth is True

    def test_without_interactive_reauth_keeps_the_deadline(self, clock):
        ctx = BACKGROUND.with_timeout(5.0).without_interactive_reauth()

        assert ctx.interactive_reauth is False
        assert ctx.remaining_secs() == 5.0

    def test_a_child_keeps_its_parents_refusal_of_interactive_reauth(self, clock):
        child = BACKGROUND.without_interactive_reauth().with_timeout(1.0)

        assert child.interactive_reauth is False
