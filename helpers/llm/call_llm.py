"""
The ONE entry point for LLM and embedding calls in PulseBoard.

    call_llm(prompt)                       -> str
    call_llm("x.jinja", context_variables) -> str   (renders ai_agents/prompts/x.jinja)
    call_llm_json(prompt)                  -> dict | list   (JSON mode + parsing)
    get_embedding(text)                    -> list[float]

Primary/fallback providers and models are set in helpers/llm/config.yml.
"""
import json
import re
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

from helpers.llm.llm_classes import build_llm, get_gemini_client, render_prompt
from helpers.logger import get_logger

logger = get_logger(__name__)

with open(Path(__file__).parent / "config.yml", "r") as f:
    CONFIG = yaml.safe_load(f)


def call_llm(
    prompt_or_template: str,
    system_prompt: Optional[str] = None,
    message_history: Optional[List[Dict[str, str]]] = None,
    context_variables: Optional[Dict[str, Any]] = None,
    json_mode: bool = False,
    model_name: Optional[str] = None,
    temperature: Optional[float] = None,
    use_fallback: bool = True,
) -> str:
    """
    Call the primary LLM, falling back to the secondary one on any error.

    Args:
        prompt_or_template: raw prompt text, or a template name ending in .jinja
        system_prompt: raw text or .jinja template for the system instruction
        message_history: [{"role": "user"|"assistant", "content": "..."}]
        context_variables: variables for the .jinja templates
        json_mode: ask the model to return JSON only
        model_name / temperature: override config for the primary model
        use_fallback: try fallbackLlm if the primary fails

    Returns:
        The model's text response.
    """
    prompt = render_prompt(prompt_or_template, context_variables)
    system = render_prompt(system_prompt, context_variables) if system_prompt else None

    attempts = [("primary", CONFIG["primaryLlm"], model_name, temperature)]
    if use_fallback and CONFIG.get("fallbackLlm"):
        attempts.append(("fallback", CONFIG["fallbackLlm"], None, None))

    errors = []
    for label, cfg, override_model, override_temp in attempts:
        llm = build_llm(cfg, override_model, override_temp)
        start = time.time()
        try:
            text = llm.generate(prompt, system=system, history=message_history, json_mode=json_mode)
            logger.info(f"{label} LLM {cfg['modelType']}/{llm.model_name} ok in {time.time() - start:.2f}s")
            return text
        except Exception as e:
            logger.warning(f"{label} LLM {cfg['modelType']}/{llm.model_name} failed: {e}")
            errors.append(f"{label}: {e}")

    raise RuntimeError("All LLM providers failed. " + " | ".join(errors))


def parse_json_response(text: str) -> Any:
    """Parse JSON from an LLM reply, tolerating ```json fences and stray text."""
    cleaned = re.sub(r"^```(?:json)?\s*|\s*```$", "", text.strip())
    try:
        return json.loads(cleaned)
    except json.JSONDecodeError:
        match = re.search(r"(\{.*\}|\[.*\])", cleaned, re.DOTALL)
        if match:
            return json.loads(match.group(1))
        raise


def call_llm_json(prompt_or_template: str, **kwargs) -> Any:
    """call_llm in JSON mode, returning the parsed object."""
    return parse_json_response(call_llm(prompt_or_template, json_mode=True, **kwargs))


def get_embedding(text: str, task_type: str = "retrieval_query") -> List[float]:
    """
    Embed text with the model in config.yml -> embedding.

    task_type: "retrieval_document" when storing, "retrieval_query" when searching.
    """
    from google.genai import types

    cfg = CONFIG["embedding"]
    if cfg["modelType"] != "gemini":
        raise ValueError(f"Unsupported embedding provider: {cfg['modelType']}")

    result = get_gemini_client().models.embed_content(
        model=cfg["modelName"],
        contents=text,
        config=types.EmbedContentConfig(
            task_type=task_type.upper(),
            output_dimensionality=cfg.get("dimension"),
        ),
    )
    vector = list(result.embeddings[0].values)
    if cfg.get("dimension") and len(vector) != cfg["dimension"]:
        raise ValueError(f"Embedding has {len(vector)} dims, expected {cfg['dimension']}")
    return vector
