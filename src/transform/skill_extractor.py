from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List

import yaml


WORD_CHARS_RE = re.compile(r"[^a-z0-9+# ]+")
SPACE_RE = re.compile(r"\s+")
TOKEN_RE = re.compile(r"[a-z0-9+#]+")

NEGATION_TOKENS = {"no", "not", "without", "excluding", "except"}
OPTIONAL_TOKENS = {"optional", "preferred", "preference", "plus", "bonus"}


@dataclass(frozen=True)
class SkillAliasRule:
    category: str
    canonical: str
    alias_tokens: tuple[str, ...]


@dataclass
class SkillSignals:
    required_skills: List[str]
    optional_skills: List[str]
    negated_skills: List[str]

    @property
    def all_detected_skills(self) -> List[str]:
        unioned = set(self.required_skills) | set(self.optional_skills) | set(self.negated_skills)
        return sorted(unioned)


class SkillExtractor:
    """Dictionary-based extractor with synonym normalization and context scoring."""

    def __init__(self, skills_path: str | Path) -> None:
        self.skills_path = Path(skills_path)
        self.rules = self._load_rules()

    @staticmethod
    def normalize_text(value: str) -> str:
        lowered = value.lower()
        cleaned = WORD_CHARS_RE.sub(" ", lowered)
        collapsed = SPACE_RE.sub(" ", cleaned).strip()
        return collapsed

    @staticmethod
    def _tokenize(value: str) -> List[str]:
        normalized = SkillExtractor.normalize_text(value)
        return [m.group(0) for m in TOKEN_RE.finditer(normalized)]

    def _load_rules(self) -> List[SkillAliasRule]:
        with self.skills_path.open("r", encoding="utf-8") as f:
            cfg = yaml.safe_load(f)

        rules: List[SkillAliasRule] = []
        skills_cfg: Dict[str, Dict[str, List[str]]] = cfg["skills"]

        for category, canonical_map in skills_cfg.items():
            for canonical, aliases in canonical_map.items():
                all_aliases = sorted(set([canonical] + aliases), key=lambda s: (-len(s), s))
                for alias in all_aliases:
                    alias_tokens = tuple(self._tokenize(alias))
                    if not alias_tokens:
                        continue
                    rules.append(
                        SkillAliasRule(
                            category=category,
                            canonical=canonical,
                            alias_tokens=alias_tokens,
                        )
                    )
        return rules

    @staticmethod
    def _is_optional_context(left: List[str], right: List[str]) -> bool:
        immediate_window = left[-1:] + right[:2]
        if any(token in OPTIONAL_TOKENS for token in immediate_window):
            return True

        right_phrase = " ".join(right[:5])
        if "nice to have" in right_phrase:
            return True

        left_phrase = " ".join(left[-4:])
        if "nice to have" in left_phrase:
            return True

        return False

    @staticmethod
    def _is_negated_context(left: List[str], right: List[str]) -> bool:
        if any(token in NEGATION_TOKENS for token in left[-4:]):
            return True
        if any(token in NEGATION_TOKENS for token in right[:2]):
            return True
        if len(right) >= 2 and right[0] == "not" and right[1] == "required":
            return True
        return False

    @staticmethod
    def _find_alias_positions(tokens: List[str], alias_tokens: tuple[str, ...]) -> List[int]:
        n = len(alias_tokens)
        if n == 0 or len(tokens) < n:
            return []

        starts: List[int] = []
        for i in range(0, len(tokens) - n + 1):
            if tuple(tokens[i : i + n]) == alias_tokens:
                starts.append(i)
        return starts

    def extract_with_signals(self, text: str) -> SkillSignals:
        tokens = self._tokenize(text)
        if not tokens:
            return SkillSignals(required_skills=[], optional_skills=[], negated_skills=[])

        required = set()
        optional = set()
        negated = set()

        for rule in self.rules:
            starts = self._find_alias_positions(tokens, rule.alias_tokens)
            if not starts:
                continue

            has_required = False
            has_optional = False
            has_negated = False

            for start in starts:
                end = start + len(rule.alias_tokens)
                left = tokens[max(0, start - 5) : start]
                right = tokens[end : end + 6]

                if self._is_negated_context(left, right):
                    has_negated = True
                elif self._is_optional_context(left, right):
                    has_optional = True
                else:
                    has_required = True

            if has_required:
                required.add(rule.canonical)
                continue
            if has_optional:
                optional.add(rule.canonical)
                continue
            if has_negated:
                negated.add(rule.canonical)

        optional -= required
        negated -= required
        negated -= optional

        return SkillSignals(
            required_skills=sorted(required),
            optional_skills=sorted(optional),
            negated_skills=sorted(negated),
        )

    def extract(self, text: str) -> List[str]:
        """Backward-compatible API returning non-negated skills."""
        signals = self.extract_with_signals(text)
        return sorted(set(signals.required_skills) | set(signals.optional_skills))
