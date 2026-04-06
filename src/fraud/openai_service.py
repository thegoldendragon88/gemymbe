"""OpenAI service for generating cross-betting fraud descriptions."""

import json
import re
from typing import Any

from src.core.config import settings
from src.core.logging import get_logger

logger = get_logger(__name__)

FALLBACK_DESCRIPTION = (
    "This case was flagged for cross-betting pattern detection. "
    "Review the rule conditions and findings below for details."
)


async def generate_cross_betting_description(
    context: dict[str, Any],
) -> tuple[str, dict[str, Any]]:
    if not settings.openai_api_key:
        logger.warning("OpenAI API key not configured; using fallback description")
        return (
            FALLBACK_DESCRIPTION,
            {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0, "model": settings.openai_model},
        )

    try:
        from openai import AsyncOpenAI

        client = AsyncOpenAI(api_key=settings.openai_api_key)

        system_prompt = (
            "You are a fraud analyst assistant. Generate a concise, professional description "
            "(2-4 sentences) explaining why a cross-betting case was flagged. Base the description "
            "on the provided fraud level, rule conditions, and findings. Use clear, factual language "
            "suitable for regulatory or compliance review. Do not include markdown or bullet points. "
            "Do not include currency symbols (e.g. $, USD) when mentioning amounts—use numbers only."
        )

        response = await client.chat.completions.create(
            model=settings.openai_model,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": json.dumps(context, indent=2)},
            ],
            timeout=settings.openai_timeout,
        )

        description = response.choices[0].message.content or FALLBACK_DESCRIPTION
        description = description.strip().replace("$", "")
        description = re.sub(r"\s+", " ", description).strip()

        usage = response.usage
        token_usage = {
            "input_tokens": usage.prompt_tokens if usage else 0,
            "output_tokens": usage.completion_tokens if usage else 0,
            "total_tokens": usage.total_tokens if usage else 0,
            "model": response.model or settings.openai_model,
        }
        return description, token_usage

    except Exception as e:
        logger.error("OpenAI description generation failed: %s", e)
        return (
            FALLBACK_DESCRIPTION,
            {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0, "model": settings.openai_model},
        )
