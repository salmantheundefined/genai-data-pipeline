"""
LLM client — abstraction layer supporting Anthropic (Claude) and OpenAI.
"""
from src.utils.logger import get_logger

logger = get_logger(__name__)


class LLMClient:
    """Unified LLM client for report generation."""

    def __init__(self, config: dict):
        self.provider = config["genai"].get("provider", "anthropic")
        self.model = config["genai"].get("model", "claude-sonnet-4-20250514")
        self.max_tokens = config["genai"].get("max_tokens", 4096)
        self.temperature = config["genai"].get("temperature", 0.3)
        self.api_key = config["genai"].get("api_key", "")

        if not self.api_key:
            logger.warning(
                "No LLM API key found. Set LLM_API_KEY in .env file. "
                "Falling back to mock report generation."
            )

    def generate(self, system_prompt: str, messages: list[dict]) -> str:
        """Send messages to the LLM and return the response text."""
        if not self.api_key:
            return self._mock_response()

        if self.provider == "anthropic":
            return self._call_anthropic(system_prompt, messages)
        elif self.provider == "openai":
            return self._call_openai(system_prompt, messages)
        else:
            raise ValueError(f"Unsupported LLM provider: {self.provider}")

    def _call_anthropic(self, system_prompt: str, messages: list[dict]) -> str:
        """Call Anthropic Claude API."""
        try:
            import anthropic

            client = anthropic.Anthropic(api_key=self.api_key)
            response = client.messages.create(
                model=self.model,
                max_tokens=self.max_tokens,
                temperature=self.temperature,
                system=system_prompt,
                messages=messages,
            )
            content = response.content[0].text
            logger.info(f"LLM | Anthropic | {response.usage.input_tokens} in / {response.usage.output_tokens} out")
            return content

        except Exception as e:
            logger.error(f"Anthropic API error: {e}")
            return self._mock_response()

    def _call_openai(self, system_prompt: str, messages: list[dict]) -> str:
        """Call OpenAI API."""
        try:
            import openai

            client = openai.OpenAI(api_key=self.api_key)
            full_messages = [{"role": "system", "content": system_prompt}] + messages

            response = client.chat.completions.create(
                model=self.model,
                max_tokens=self.max_tokens,
                temperature=self.temperature,
                messages=full_messages,
            )
            content = response.choices[0].message.content
            logger.info(
                f"LLM | OpenAI | {response.usage.prompt_tokens} in / "
                f"{response.usage.completion_tokens} out"
            )
            return content

        except Exception as e:
            logger.error(f"OpenAI API error: {e}")
            return self._mock_response()

    def _mock_response(self) -> str:
        """Fallback mock report when no API key is available."""
        return """## Data Quality Report (Mock — No API Key)

### Executive Summary
This is a mock report generated because no LLM API key was configured.
Set `LLM_API_KEY` in your `.env` file to enable AI-powered report generation.

### How to Enable AI Reports
1. Get an API key from [Anthropic](https://console.anthropic.com/) or [OpenAI](https://platform.openai.com/)
2. Create a `.env` file in the project root
3. Add: `LLM_API_KEY=your-key-here`
4. Re-run the pipeline

The quality metrics were still computed successfully — only the natural language
report generation requires the API key.
"""
