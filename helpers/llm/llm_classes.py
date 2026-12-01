"""
Provider wrappers. Each provider exposes one method:

    generate(prompt, system, history, json_mode) -> str

API keys are read here and only here (from .env).
"""
import os
from functools import lru_cache
from pathlib import Path
from typing import Any, Dict, List, Optional

from dotenv import load_dotenv
from jinja2 import Environment, FileSystemLoader, StrictUndefined

from helpers.logger import get_logger

load_dotenv()
logger = get_logger(__name__)

PROMPTS_DIR = Path(__file__).resolve().parents[2] / "ai_agents" / "prompts"
_jinja = Environment(loader=FileSystemLoader(str(PROMPTS_DIR)), undefined=StrictUndefined)


def _require_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise EnvironmentError(f"{name} is not set in .env")
    return value


def get_gemini_api_key() -> str:
    return _require_env("GEMINI_API_KEY")


@lru_cache(maxsize=1)
def get_gemini_client():
    """Shared google-genai client (one per process)."""
    from google import genai
    return genai.Client(api_key=get_gemini_api_key())


def render_prompt(template_or_text: str, variables: Optional[Dict[str, Any]] = None) -> str:
    """Render ai_agents/prompts/<name>.jinja, or return raw text unchanged."""
    if template_or_text.endswith(".jinja"):
        return _jinja.get_template(template_or_text).render(**(variables or {}))
    return template_or_text


# History format everywhere: [{"role": "user" | "assistant", "content": "..."}]
Message = Dict[str, str]


class LLM:
    """Base provider."""

    def __init__(self, model_name: str, max_tokens: int = 4096,
                 temperature: Optional[float] = None, endpoint: Optional[str] = None):
        self.model_name = model_name
        self.max_tokens = max_tokens
        self.temperature = temperature
        self.endpoint = endpoint

    def generate(self, prompt: str, system: Optional[str] = None,
                 history: Optional[List[Message]] = None, json_mode: bool = False) -> str:
        raise NotImplementedError


class GeminiLLM(LLM):
    def generate(self, prompt, system=None, history=None, json_mode=False) -> str:
        from google.genai import types

        contents = [
            types.Content(role="model" if m["role"] == "assistant" else "user",
                          parts=[types.Part(text=m["content"])])
            for m in (history or [])
        ]
        contents.append(types.Content(role="user", parts=[types.Part(text=prompt)]))

        config = types.GenerateContentConfig(
            system_instruction=system or None,
            max_output_tokens=self.max_tokens,
            response_mime_type="application/json" if json_mode else None,
        )
        if self.temperature is not None:
            config.temperature = self.temperature

        response = get_gemini_client().models.generate_content(
            model=self.model_name, contents=contents, config=config
        )
        text = response.text
        if not text:
            raise RuntimeError(f"Gemini returned no text (finish reason: "
                               f"{getattr(response.candidates[0], 'finish_reason', '?') if response.candidates else 'blocked'})")
        return text


class CohereLLM(LLM):
    def generate(self, prompt, system=None, history=None, json_mode=False) -> str:
        import cohere

        client = cohere.ClientV2(api_key=_require_env("COHERE_API_KEY"))
        messages = ([{"role": "system", "content": system}] if system else []) + \
                   list(history or []) + [{"role": "user", "content": prompt}]
        kwargs: Dict[str, Any] = {"model": self.model_name, "messages": messages,
                                  "max_tokens": self.max_tokens}
        if self.temperature is not None:
            kwargs["temperature"] = self.temperature
        if json_mode:
            kwargs["response_format"] = {"type": "json_object"}
        response = client.chat(**kwargs)
        return "".join(part.text for part in response.message.content if getattr(part, "text", None))


class OpenAICompatibleLLM(LLM):
    """OpenAI and any OpenAI-compatible API (TogetherAI)."""
    api_key_env = "OPENAI_API_KEY"

    def generate(self, prompt, system=None, history=None, json_mode=False) -> str:
        from openai import OpenAI

        client = OpenAI(api_key=_require_env(self.api_key_env), base_url=self.endpoint or None)
        messages = ([{"role": "system", "content": system}] if system else []) + \
                   list(history or []) + [{"role": "user", "content": prompt}]
        kwargs: Dict[str, Any] = {"model": self.model_name, "messages": messages,
                                  "max_tokens": self.max_tokens}
        if self.temperature is not None:
            kwargs["temperature"] = self.temperature
        if json_mode:
            kwargs["response_format"] = {"type": "json_object"}
        response = client.chat.completions.create(**kwargs)
        return response.choices[0].message.content or ""


class TogetherAILLM(OpenAICompatibleLLM):
    api_key_env = "TOGETHER_API_KEY"


PROVIDERS = {
    "gemini": GeminiLLM,
    "cohere": CohereLLM,
    "openai": OpenAICompatibleLLM,
    "togetherai": TogetherAILLM,
}


def build_llm(config: Dict[str, Any], model_name: Optional[str] = None,
              temperature: Optional[float] = None) -> LLM:
    model_type = config["modelType"].lower()
    if model_type not in PROVIDERS:
        raise ValueError(f"Unsupported model type: {model_type}")
    return PROVIDERS[model_type](
        model_name=model_name or config["modelName"],
        max_tokens=config.get("max_tokens", 4096),
        temperature=temperature if temperature is not None else config.get("temperature"),
        endpoint=config.get("endpoint"),
    )
