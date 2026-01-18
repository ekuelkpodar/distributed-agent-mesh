"""
Unit tests for vector clock implementation.
"""

import pytest

from coordination.vector_clock import VectorClock, compare_clocks, merge_clocks


class TestVectorClock:
    """Tests for VectorClock class."""

    def test_init_empty(self):
        """Test creating empty vector clock."""
        clock = VectorClock()
        assert clock.clock == {}
        assert clock.agent_id == ""

    def test_init_with_agent_id(self):
        """Test creating vector clock with agent ID."""
        clock = VectorClock(agent_id="agent-1")
        assert clock.agent_id == "agent-1"
        assert clock.clock == {"agent-1": 0}

    def test_increment(self):
        """Test incrementing clock."""
        clock = VectorClock(agent_id="agent-1")
        clock.increment()
        assert clock.clock["agent-1"] == 1

        clock.increment()
        assert clock.clock["agent-1"] == 2

    def test_increment_returns_self(self):
        """Test increment returns self for chaining."""
        clock = VectorClock(agent_id="agent-1")
        result = clock.increment()
        assert result is clock

    def test_update_merges_clocks(self):
        """Test update merges with other clock."""
        clock_a = VectorClock(agent_id="agent-1")
        clock_a.increment()  # {agent-1: 1}

        clock_b = VectorClock(agent_id="agent-2")
        clock_b.increment()
        clock_b.increment()  # {agent-2: 2}

        clock_a.update(clock_b)

        # Should have max of both, plus increment
        assert clock_a.clock["agent-1"] == 2  # incremented
        assert clock_a.clock["agent-2"] == 2

    def test_happens_before_true(self):
        """Test happens_before returns true when clock precedes."""
        clock_a = VectorClock(agent_id="agent-1")
        clock_a.increment()  # {agent-1: 1}

        clock_b = clock_a.copy()
        clock_b.increment()  # {agent-1: 2}

        assert clock_a.happens_before(clock_b)
        assert not clock_b.happens_before(clock_a)

    def test_happens_before_false_equal(self):
        """Test happens_before returns false for equal clocks."""
        clock_a = VectorClock(agent_id="agent-1")
        clock_a.increment()

        clock_b = clock_a.copy()

        assert not clock_a.happens_before(clock_b)
        assert not clock_b.happens_before(clock_a)

    def test_concurrent_detection(self):
        """Test detecting concurrent events."""
        clock_a = VectorClock(agent_id="agent-1")
        clock_a.increment()  # {agent-1: 1}

        clock_b = VectorClock(agent_id="agent-2")
        clock_b.increment()  # {agent-2: 1}

        assert clock_a.concurrent(clock_b)
        assert clock_b.concurrent(clock_a)

    def test_concurrent_false_causal(self):
        """Test concurrent returns false for causal events."""
        clock_a = VectorClock(agent_id="agent-1")
        clock_a.increment()

        clock_b = clock_a.copy()
        clock_b.agent_id = "agent-2"
        clock_b.increment()

        assert not clock_a.concurrent(clock_b)

    def test_equality(self):
        """Test clock equality."""
        clock_a = VectorClock(clock={"agent-1": 1, "agent-2": 2}, agent_id="agent-1")
        clock_b = VectorClock(clock={"agent-1": 1, "agent-2": 2}, agent_id="agent-1")

        assert clock_a == clock_b

    def test_inequality(self):
        """Test clock inequality."""
        clock_a = VectorClock(clock={"agent-1": 1}, agent_id="agent-1")
        clock_b = VectorClock(clock={"agent-1": 2}, agent_id="agent-1")

        assert clock_a != clock_b

    def test_comparison_operators(self):
        """Test comparison operators."""
        clock_a = VectorClock(agent_id="agent-1")
        clock_a.increment()

        clock_b = clock_a.copy()
        clock_b.increment()

        assert clock_a < clock_b
        assert clock_a <= clock_b
        assert clock_b > clock_a
        assert clock_b >= clock_a

    def test_copy(self):
        """Test copying clock."""
        clock_a = VectorClock(agent_id="agent-1")
        clock_a.increment()

        clock_b = clock_a.copy()

        assert clock_a == clock_b
        assert clock_a is not clock_b

        # Modifying copy doesn't affect original
        clock_b.increment()
        assert clock_a != clock_b

    def test_serialization(self):
        """Test to_dict and from_dict."""
        clock = VectorClock(clock={"a": 1, "b": 2}, agent_id="a")

        data = clock.to_dict()
        restored = VectorClock.from_dict(data)

        assert restored == clock
        assert restored.agent_id == clock.agent_id

    def test_json_serialization(self):
        """Test JSON serialization."""
        clock = VectorClock(clock={"a": 1}, agent_id="a")

        json_str = clock.to_json()
        restored = VectorClock.from_json(json_str)

        assert restored == clock

    def test_get_set(self):
        """Test get and set methods."""
        clock = VectorClock(agent_id="agent-1")

        clock.set("agent-2", 5)
        assert clock.get("agent-2") == 5
        assert clock.get("agent-3") == 0  # Default

    def test_agents_property(self):
        """Test agents property."""
        clock = VectorClock(clock={"a": 1, "b": 2, "c": 3}, agent_id="a")
        assert clock.agents == {"a", "b", "c"}

    def test_max_time(self):
        """Test max_time property."""
        clock = VectorClock(clock={"a": 1, "b": 5, "c": 3}, agent_id="a")
        assert clock.max_time == 5

    def test_sum_time(self):
        """Test sum_time property."""
        clock = VectorClock(clock={"a": 1, "b": 2, "c": 3}, agent_id="a")
        assert clock.sum_time == 6

    def test_hash(self):
        """Test hashability."""
        clock_a = VectorClock(clock={"a": 1}, agent_id="a")
        clock_b = VectorClock(clock={"a": 1}, agent_id="a")

        assert hash(clock_a) == hash(clock_b)

        # Can be used in sets
        clock_set = {clock_a, clock_b}
        assert len(clock_set) == 1

    def test_str_representation(self):
        """Test string representation."""
        clock = VectorClock(clock={"a": 1, "b": 2}, agent_id="a")
        s = str(clock)

        assert "VC[" in s
        assert "a:1" in s
        assert "b:2" in s


class TestCompareClocks:
    """Tests for compare_clocks function."""

    def test_equal(self):
        """Test comparing equal clocks."""
        clock_a = VectorClock(clock={"a": 1}, agent_id="a")
        clock_b = VectorClock(clock={"a": 1}, agent_id="a")

        assert compare_clocks(clock_a, clock_b) == "equal"

    def test_before(self):
        """Test clock A before clock B."""
        clock_a = VectorClock(clock={"a": 1}, agent_id="a")
        clock_b = VectorClock(clock={"a": 2}, agent_id="a")

        assert compare_clocks(clock_a, clock_b) == "before"

    def test_after(self):
        """Test clock A after clock B."""
        clock_a = VectorClock(clock={"a": 2}, agent_id="a")
        clock_b = VectorClock(clock={"a": 1}, agent_id="a")

        assert compare_clocks(clock_a, clock_b) == "after"

    def test_concurrent(self):
        """Test concurrent clocks."""
        clock_a = VectorClock(clock={"a": 1}, agent_id="a")
        clock_b = VectorClock(clock={"b": 1}, agent_id="b")

        assert compare_clocks(clock_a, clock_b) == "concurrent"


class TestMergeClocks:
    """Tests for merge_clocks function."""

    def test_merge_single(self):
        """Test merging single clock."""
        clock = VectorClock(clock={"a": 1}, agent_id="a")
        merged = merge_clocks(clock)

        assert merged.clock == {"a": 1}

    def test_merge_multiple(self):
        """Test merging multiple clocks."""
        clock_a = VectorClock(clock={"a": 1, "b": 2}, agent_id="a")
        clock_b = VectorClock(clock={"b": 3, "c": 1}, agent_id="b")

        merged = merge_clocks(clock_a, clock_b)

        assert merged.clock["a"] == 1
        assert merged.clock["b"] == 3  # max
        assert merged.clock["c"] == 1

    def test_merge_empty(self):
        """Test merging no clocks."""
        merged = merge_clocks()
        assert merged.clock == {}


class TestCausalityScenarios:
    """Test realistic causality scenarios."""

    def test_simple_causality_chain(self):
        """Test A -> B -> C causality."""
        clock_a = VectorClock(agent_id="a")
        clock_a.increment()  # Event at A

        clock_b = VectorClock(agent_id="b")
        clock_b.update(clock_a)  # B receives from A

        clock_c = VectorClock(agent_id="c")
        clock_c.update(clock_b)  # C receives from B

        assert clock_a.happens_before(clock_b)
        assert clock_b.happens_before(clock_c)
        assert clock_a.happens_before(clock_c)

    def test_branching_causality(self):
        """Test A -> B and A -> C (B and C concurrent)."""
        clock_a = VectorClock(agent_id="a")
        clock_a.increment()

        clock_b = VectorClock(agent_id="b")
        clock_b.update(clock_a)

        clock_c = VectorClock(agent_id="c")
        clock_c.update(clock_a)

        assert clock_a.happens_before(clock_b)
        assert clock_a.happens_before(clock_c)
        assert clock_b.concurrent(clock_c)

    def test_merging_branches(self):
        """Test merging concurrent branches."""
        # Initial event at A
        clock_a = VectorClock(agent_id="a")
        clock_a.increment()

        # B and C receive from A independently
        clock_b = VectorClock(agent_id="b")
        clock_b.update(clock_a)

        clock_c = VectorClock(agent_id="c")
        clock_c.update(clock_a)

        # D receives from both B and C
        clock_d = VectorClock(agent_id="d")
        clock_d.update(clock_b)
        clock_d.update(clock_c)

        # D should happen after both B and C
        assert clock_b.happens_before(clock_d)
        assert clock_c.happens_before(clock_d)
