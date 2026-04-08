"""
LLM client — uses LangChain to abstract over Anthropic (Claude) and OpenAI.
Supports chain invocation with structured prompts.
"""
from src.utils.logger import get_logger

logger = get_logger(__name__)


def get_llm(config: dict):
    """
    Create a LangChain LLM instance based on config.

    Returns:
        LangChain BaseChatModel or None if no API key.
    """
    provider = config["genai"].get("provider", "anthropic")
    model = config["genai"].get("model", "claude-sonnet-4-20250514")
    temperature = config["genai"].get("temperature", 0.3)
    max_tokens = config["genai"].get("max_tokens", 4096)
    api_key = config["genai"].get("api_key", "")

    if not api_key:
        logger.warning(
            "No LLM API key found. Set LLM_API_KEY in .env file. "
            "Falling back to mock report generation."
        )
        return None

    try:
        if provider == "anthropic":
            from langchain_anthropic import ChatAnthropic
            return ChatAnthropic(
                model=model,
                temperature=temperature,
                max_tokens=max_tokens,
                anthropic_api_key=api_key,
            )
        elif provider == "openai":
            from langchain_openai import ChatOpenAI
            return ChatOpenAI(
                model=model,
                temperature=temperature,
                max_tokens=max_tokens,
                openai_api_key=api_key,
            )
        else:
            raise ValueError(f"Unsupported LLM provider: {provider}")

    except ImportError as e:
        logger.error(
            f"Missing LangChain provider package: {e}. "
            f"Install with: pip install langchain-anthropic (or langchain-openai)"
        )
        return None
    except Exception as e:
        logger.error(f"Failed to initialize LLM: {e}")
        return None


def get_mock_response() -> str:
    """Fallback mock report when no API key is available."""
    return """## Data Quality Report (Mock - No API Key)

### Executive Summary
This is a mock report generated because no LLM API key was configured.
Set `LLM_API_KEY` in your `.env` file to enable AI-powered report generation.

### How to Enable AI Reports
1. Get an API key from [Anthropic](https://console.anthropic.com/) or [OpenAI](https://platform.openai.com/)
2. Create a `.env` file in the project root
3. Add: `LLM_API_KEY=your-key-here`
4. Re-run the pipeline

The quality metrics were still computed successfully - only the natural language
report generation requires the API key.
"""
