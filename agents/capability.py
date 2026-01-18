"""
Agent Capability Definitions and Matching.

Provides capability modeling for agents in the distributed mesh:
- Capability definition with version and parameters
- Capability requirements specification
- Matching logic for finding capable agents
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set


@dataclass
class AgentCapability:
    """
    Represents a capability that an agent possesses.

    Capabilities describe what an agent can do, such as:
    - Task types it can execute
    - Protocols it supports
    - Resources it can access

    Attributes:
        name: Capability identifier (e.g., "data-processing", "ml-inference")
        version: Semantic version string (e.g., "1.0.0")
        parameters: Capability-specific parameters
        confidence: Confidence level (0.0 to 1.0)
        metadata: Additional capability metadata
    """

    name: str
    version: str = "1.0"
    parameters: Dict[str, Any] = field(default_factory=dict)
    confidence: float = 1.0
    metadata: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Validate capability data."""
        if not self.name:
            raise ValueError("Capability name cannot be empty")

        if not 0.0 <= self.confidence <= 1.0:
            raise ValueError("Confidence must be between 0.0 and 1.0")

    def matches_requirement(self, requirement: CapabilityRequirement) -> bool:
        """
        Check if this capability satisfies a requirement.

        Args:
            requirement: The capability requirement to check

        Returns:
            True if this capability satisfies the requirement
        """
        # Name must match
        if self.name != requirement.name:
            return False

        # Version must be >= minimum if specified
        if requirement.min_version:
            if not self._version_gte(self.version, requirement.min_version):
                return False

        # Confidence must be >= minimum if specified
        if requirement.min_confidence is not None:
            if self.confidence < requirement.min_confidence:
                return False

        # All required parameters must be present
        for param_name in requirement.required_parameters:
            if param_name not in self.parameters:
                return False

        return True

    @staticmethod
    def _version_gte(v1: str, v2: str) -> bool:
        """Check if version v1 >= v2 using semantic versioning."""
        def parse_version(v: str) -> List[int]:
            # Extract numeric parts
            parts = re.findall(r"\d+", v)
            return [int(p) for p in parts] if parts else [0]

        parts1 = parse_version(v1)
        parts2 = parse_version(v2)

        # Pad shorter version with zeros
        max_len = max(len(parts1), len(parts2))
        parts1.extend([0] * (max_len - len(parts1)))
        parts2.extend([0] * (max_len - len(parts2)))

        return parts1 >= parts2

    def to_dict(self) -> Dict[str, Any]:
        """Serialize to dictionary."""
        return {
            "name": self.name,
            "version": self.version,
            "parameters": self.parameters,
            "confidence": self.confidence,
            "metadata": self.metadata,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> AgentCapability:
        """Deserialize from dictionary."""
        return cls(
            name=data["name"],
            version=data.get("version", "1.0"),
            parameters=data.get("parameters", {}),
            confidence=data.get("confidence", 1.0),
            metadata=data.get("metadata", {}),
        )

    def __hash__(self) -> int:
        """Make capability hashable."""
        return hash((self.name, self.version))

    def __eq__(self, other: object) -> bool:
        """Check equality."""
        if not isinstance(other, AgentCapability):
            return NotImplemented
        return self.name == other.name and self.version == other.version


@dataclass
class CapabilityRequirement:
    """
    Specifies a requirement for an agent capability.

    Used to find agents that can handle specific tasks.

    Attributes:
        name: Required capability name
        min_version: Minimum required version (optional)
        min_confidence: Minimum confidence level (optional)
        required_parameters: Parameters that must be present
        preferred_parameters: Parameters that are preferred but not required
    """

    name: str
    min_version: Optional[str] = None
    min_confidence: Optional[float] = None
    required_parameters: Set[str] = field(default_factory=set)
    preferred_parameters: Set[str] = field(default_factory=set)

    def to_dict(self) -> Dict[str, Any]:
        """Serialize to dictionary."""
        return {
            "name": self.name,
            "min_version": self.min_version,
            "min_confidence": self.min_confidence,
            "required_parameters": list(self.required_parameters),
            "preferred_parameters": list(self.preferred_parameters),
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> CapabilityRequirement:
        """Deserialize from dictionary."""
        return cls(
            name=data["name"],
            min_version=data.get("min_version"),
            min_confidence=data.get("min_confidence"),
            required_parameters=set(data.get("required_parameters", [])),
            preferred_parameters=set(data.get("preferred_parameters", [])),
        )


@dataclass
class CapabilityMatch:
    """
    Result of matching a capability against a requirement.

    Attributes:
        capability: The matched capability
        requirement: The requirement that was matched
        score: Match score (0.0 to 1.0)
        missing_preferred: Preferred parameters that are missing
    """

    capability: AgentCapability
    requirement: CapabilityRequirement
    score: float
    missing_preferred: Set[str] = field(default_factory=set)


class CapabilityMatcher:
    """
    Matches agent capabilities against requirements.

    Provides scoring and ranking of agents based on
    how well their capabilities match requirements.

    Example:
        >>> matcher = CapabilityMatcher()
        >>> requirement = CapabilityRequirement(name="ml-inference", min_version="2.0")
        >>> matches = matcher.find_matches([agent1, agent2], requirement)
    """

    def __init__(
        self,
        version_weight: float = 0.3,
        confidence_weight: float = 0.4,
        parameter_weight: float = 0.3,
    ):
        """
        Initialize capability matcher.

        Args:
            version_weight: Weight for version matching in score
            confidence_weight: Weight for confidence level in score
            parameter_weight: Weight for parameter matching in score
        """
        self.version_weight = version_weight
        self.confidence_weight = confidence_weight
        self.parameter_weight = parameter_weight

    def match(
        self,
        capability: AgentCapability,
        requirement: CapabilityRequirement,
    ) -> Optional[CapabilityMatch]:
        """
        Match a single capability against a requirement.

        Args:
            capability: The capability to check
            requirement: The requirement to match against

        Returns:
            CapabilityMatch if matched, None if not
        """
        if not capability.matches_requirement(requirement):
            return None

        # Calculate match score
        score = self._calculate_score(capability, requirement)

        # Find missing preferred parameters
        missing_preferred = requirement.preferred_parameters - set(
            capability.parameters.keys()
        )

        return CapabilityMatch(
            capability=capability,
            requirement=requirement,
            score=score,
            missing_preferred=missing_preferred,
        )

    def _calculate_score(
        self,
        capability: AgentCapability,
        requirement: CapabilityRequirement,
    ) -> float:
        """Calculate match score for a capability."""
        score = 0.0

        # Version score (higher version = better)
        version_score = 1.0  # Base score if version matches
        if requirement.min_version:
            # Bonus for exceeding minimum version
            if capability._version_gte(capability.version, requirement.min_version):
                version_score = 1.0
        score += version_score * self.version_weight

        # Confidence score
        confidence_score = capability.confidence
        if requirement.min_confidence:
            # Normalize confidence above minimum
            confidence_score = (capability.confidence - requirement.min_confidence) / (
                1.0 - requirement.min_confidence
            )
            confidence_score = max(0.0, min(1.0, confidence_score))
        score += confidence_score * self.confidence_weight

        # Parameter score
        all_params = requirement.required_parameters | requirement.preferred_parameters
        if all_params:
            matched_params = all_params & set(capability.parameters.keys())
            param_score = len(matched_params) / len(all_params)
        else:
            param_score = 1.0
        score += param_score * self.parameter_weight

        return score

    def find_best_match(
        self,
        capabilities: List[AgentCapability],
        requirement: CapabilityRequirement,
    ) -> Optional[CapabilityMatch]:
        """
        Find the best matching capability for a requirement.

        Args:
            capabilities: List of capabilities to search
            requirement: The requirement to match

        Returns:
            Best CapabilityMatch or None if no match found
        """
        matches = []

        for cap in capabilities:
            match = self.match(cap, requirement)
            if match:
                matches.append(match)

        if not matches:
            return None

        # Return highest score
        return max(matches, key=lambda m: m.score)

    def find_all_matches(
        self,
        capabilities: List[AgentCapability],
        requirement: CapabilityRequirement,
        min_score: float = 0.0,
    ) -> List[CapabilityMatch]:
        """
        Find all matching capabilities, sorted by score.

        Args:
            capabilities: List of capabilities to search
            requirement: The requirement to match
            min_score: Minimum score threshold

        Returns:
            List of CapabilityMatch sorted by score (descending)
        """
        matches = []

        for cap in capabilities:
            match = self.match(cap, requirement)
            if match and match.score >= min_score:
                matches.append(match)

        # Sort by score descending
        matches.sort(key=lambda m: m.score, reverse=True)
        return matches

    def can_fulfill_requirements(
        self,
        capabilities: List[AgentCapability],
        requirements: List[CapabilityRequirement],
    ) -> bool:
        """
        Check if a set of capabilities can fulfill all requirements.

        Args:
            capabilities: Available capabilities
            requirements: Required capabilities

        Returns:
            True if all requirements can be fulfilled
        """
        for req in requirements:
            match = self.find_best_match(capabilities, req)
            if not match:
                return False

        return True


# Predefined common capabilities

CAPABILITY_COORDINATION = AgentCapability(
    name="coordination",
    version="1.0",
    parameters={"protocols": ["pbft", "raft"]},
)

CAPABILITY_TASK_EXECUTION = AgentCapability(
    name="task-execution",
    version="1.0",
    parameters={"max_concurrent": 10},
)

CAPABILITY_DATA_PROCESSING = AgentCapability(
    name="data-processing",
    version="1.0",
    parameters={"formats": ["json", "csv", "parquet"]},
)

CAPABILITY_ML_INFERENCE = AgentCapability(
    name="ml-inference",
    version="2.0",
    parameters={"frameworks": ["pytorch", "tensorflow"]},
    confidence=0.95,
)
