from pathlib import Path

from src.transform.skill_extractor import SkillExtractor


def test_extract_skills_aliases() -> None:
    extractor = SkillExtractor(Path("config/skills.yml"))
    text = "We use Amazon Web Services, Apache Spark, SQL, and Airflow."

    found = extractor.extract(text)

    assert "aws" in found
    assert "spark" in found
    assert "sql" in found
    assert "airflow" in found


def test_extract_signals_negation_and_optional() -> None:
    extractor = SkillExtractor(Path("config/skills.yml"))
    text = (
        "We use Python and SQL daily. "
        "Spark is preferred. "
        "Airflow is nice to have. "
        "No Terraform required."
    )

    signals = extractor.extract_with_signals(text)

    assert "python" in signals.required_skills
    assert "sql" in signals.required_skills
    assert "spark" in signals.optional_skills
    assert "airflow" in signals.optional_skills
    assert "terraform" in signals.negated_skills


def test_required_overrides_negated_for_same_skill() -> None:
    extractor = SkillExtractor(Path("config/skills.yml"))
    text = "No Spark needed in legacy stack, but the new role requires Spark and Python."

    signals = extractor.extract_with_signals(text)

    assert "spark" in signals.required_skills
    assert "spark" not in signals.negated_skills
