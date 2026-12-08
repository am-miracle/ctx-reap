import os

from openai import OpenAI


def main():
    client = OpenAI(base_url="http://127.0.0.1:8080/v1")
    with client.chat.completions.create(
        model=os.environ["OPENAI_MODEL"],
        messages=[{"role": "user", "content": "What is a context window?"}],
        stream=True,
    ) as stream:
        for chunk in stream:
            for choice in chunk.choices:
                print(choice.delta.content or "", end="", flush=True)
    print()


if __name__ == "__main__":
    main()
