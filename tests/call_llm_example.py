"""
Smoke test for the LLM layer (needs GEMINI_API_KEY in .env).

    python -m tests.call_llm_example
"""
from helpers.llm.call_llm import call_llm, call_llm_json, get_embedding


def main():
    print("Text:", call_llm("In one sentence, what does a data analyst do?"))
    print("JSON:", call_llm_json('Return {"top_chart_types": [three common chart types]} as JSON.'))
    print("Embedding dims:", len(get_embedding("monthly revenue by region")))


if __name__ == "__main__":
    main()
