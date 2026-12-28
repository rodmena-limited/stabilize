#!/usr/bin/env python3
"""
LLM Example - Demonstrates workflows whose stages call a language model.

This example shows how to:
1. Create a custom Task that calls a model through LLMClient
2. Generate text completions
3. Build LLM-powered processing pipelines

Requirements:
    A server that speaks the OpenAI chat-completions format:
    OPENAI_API_KEY, and OPENAI_BASE_URL unless it is api.openai.com
    LLM_EXAMPLE_MODEL names the model (default: gpt-4o-mini)

Run with:
    python examples/llm-example.py
"""

import json
import logging

logging.basicConfig(level=logging.ERROR)

from llm_example_pipelines import example_parallel_generation, example_processing_pipeline
from llm_example_support import setup_pipeline_runner

from stabilize import (
    SqliteQueue,
    SqliteWorkflowStore,
    StageExecution,
    TaskExecution,
    Workflow,
    WorkflowStatus,
)


# =============================================================================
# Example 1: Simple Text Generation
# =============================================================================


def example_simple_generation() -> None:
    """Generate text with a simple prompt."""
    print("\n" + "=" * 60)
    print("Example 1: Simple Text Generation")
    print("=" * 60)

    store = SqliteWorkflowStore("sqlite:///:memory:", create_tables=True)
    queue = SqliteQueue("sqlite:///:memory:", table_name="queue_messages")
    queue._create_table()
    processor, orchestrator = setup_pipeline_runner(store, queue)

    workflow = Workflow.create(
        application="llm-example",
        name="Simple Generation",
        stages=[
            StageExecution(
                ref_id="1",
                type="generate",
                name="Generate Text",
                context={
                    "prompt": "Explain what a workflow engine is in 2-3 sentences.",
                    "temperature": 0.7,
                    "max_tokens": 150,
                },
                tasks=[
                    TaskExecution.create(
                        name="Generate",
                        implementing_class="generate",
                        stage_start=True,
                        stage_end=True,
                    ),
                ],
            ),
        ],
    )

    store.store(workflow)
    orchestrator.start(workflow)
    processor.process_all(timeout=180.0)

    result = store.retrieve(workflow.id)
    print(f"\nWorkflow Status: {result.status}")
    if result.status == WorkflowStatus.SUCCEEDED:
        response = result.stages[0].outputs.get("response", "")
        tokens = result.stages[0].outputs.get("total_tokens", 0)
        print(f"\nResponse ({tokens} tokens):")
        print("-" * 40)
        print(response)


# =============================================================================
# Example 2: Text with System Prompt
# =============================================================================


def example_with_system_prompt() -> None:
    """Generate text with a system prompt for role/context."""
    print("\n" + "=" * 60)
    print("Example 2: Text with System Prompt")
    print("=" * 60)

    store = SqliteWorkflowStore("sqlite:///:memory:", create_tables=True)
    queue = SqliteQueue("sqlite:///:memory:", table_name="queue_messages")
    queue._create_table()
    processor, orchestrator = setup_pipeline_runner(store, queue)

    workflow = Workflow.create(
        application="llm-example",
        name="System Prompt",
        stages=[
            StageExecution(
                ref_id="1",
                type="generate",
                name="Technical Explanation",
                context={
                    "system": "You are a senior software architect. Provide clear, technical explanations. Be concise.",
                    "prompt": "What are the benefits of using a DAG (Directed Acyclic Graph) for workflow orchestration?",
                    "temperature": 0.5,
                    "max_tokens": 200,
                },
                tasks=[
                    TaskExecution.create(
                        name="Generate",
                        implementing_class="generate",
                        stage_start=True,
                        stage_end=True,
                    ),
                ],
            ),
        ],
    )

    store.store(workflow)
    orchestrator.start(workflow)
    processor.process_all(timeout=180.0)

    result = store.retrieve(workflow.id)
    print(f"\nWorkflow Status: {result.status}")
    if result.status == WorkflowStatus.SUCCEEDED:
        response = result.stages[0].outputs.get("response", "")
        print("\nResponse:")
        print("-" * 40)
        print(response)


# =============================================================================
# Example 3: JSON Structured Output
# =============================================================================


def example_json_output() -> None:
    """Generate structured JSON output."""
    print("\n" + "=" * 60)
    print("Example 3: JSON Structured Output")
    print("=" * 60)

    store = SqliteWorkflowStore("sqlite:///:memory:", create_tables=True)
    queue = SqliteQueue("sqlite:///:memory:", table_name="queue_messages")
    queue._create_table()
    processor, orchestrator = setup_pipeline_runner(store, queue)

    workflow = Workflow.create(
        application="llm-example",
        name="JSON Output",
        stages=[
            StageExecution(
                ref_id="1",
                type="generate",
                name="Generate JSON",
                context={
                    "system": "You are a JSON generator. Output only valid JSON, no markdown or explanation.",
                    "prompt": """Generate a JSON object describing a software project with these fields:
- name: string
- version: string (semver)
- description: string (1 sentence)
- features: array of 3 strings
- status: one of "alpha", "beta", "stable"
""",
                    "temperature": 0.3,
                    "format": "json",
                },
                tasks=[
                    TaskExecution.create(
                        name="Generate JSON",
                        implementing_class="generate",
                        stage_start=True,
                        stage_end=True,
                    ),
                ],
            ),
        ],
    )

    store.store(workflow)
    orchestrator.start(workflow)
    processor.process_all(timeout=180.0)

    result = store.retrieve(workflow.id)
    print(f"\nWorkflow Status: {result.status}")
    if result.status == WorkflowStatus.SUCCEEDED:
        json_output = result.stages[0].outputs.get("json")
        if json_output:
            print("\nParsed JSON:")
            print("-" * 40)
            print(json.dumps(json_output, indent=2))
        else:
            print("\nRaw Response:")
            print(result.stages[0].outputs.get("response", ""))


# =============================================================================
# Main
# =============================================================================


if __name__ == "__main__":
    print("Stabilize LLM Examples")
    print("=" * 60)
    print("Requires: OPENAI_API_KEY, and OPENAI_BASE_URL unless it is api.openai.com")

    example_simple_generation()
    example_with_system_prompt()
    example_json_output()
    example_processing_pipeline()
    example_parallel_generation()

    print("\n" + "=" * 60)
    print("All examples completed!")
    print("=" * 60)
