"""ai/business_assistant.py â€” chat-style Q&A and narrative summaries over the Gold layer."""
from __future__ import annotations

from ai import prompt_library
from ai.provider_router import infer



def calculate_business_kpis(df, report=None) -> dict:
    """Calculate meaningful business KPIs without summing identifier columns."""
    kpis = {
        "Record count": int(len(df)),
    }

    id_columns = {
        c for c in df.columns
        if c.lower() == "id"
        or c.lower().endswith("_id")
        or c.lower().endswith("_key")
    }

    order_column = next(
        (c for c in df.columns if c.lower() in {"order_id", "orderid"}),
        None,
    )

    if order_column:
        kpis["Distinct orders"] = int(df[order_column].nunique())

    numeric = df.select_dtypes(include="number")

    for column in numeric.columns:
        if column not in id_columns:
            kpis[f"Total {column}"] = round(float(numeric[column].sum()), 2)

    if "status" in df.columns:
        kpis["Order status distribution"] = (
            df["status"].value_counts(dropna=False).to_dict()
        )

    if report:
        kpis["Execution report"] = report

    return kpis

def summarize_kpis(kpis: dict) -> dict:
    resp = infer(prompt_library.business_prompt(kpis), system=prompt_library.BUSINESS_SYSTEM_PROMPT)
    return {"summary": resp.text, "provider": resp.provider}


def ask(
    question: str,
    kpis: dict,
    data_preview_md: str,
    source_name: str = "Selected dataset",
) -> dict:
    system = prompt_library.BUSINESS_SYSTEM_PROMPT
    prompt = (
        f"Data source: {source_name}\n"
        + "Use only the supplied data and KPIs. Do not assume this is a Gold layer.\n"
        + "\n".join(f"- {k}: {v}" for k, v in kpis.items())
        + f"\n\nSelected data preview:\n{data_preview_md}"
        + f"\n\nUser question: {question}\n\nAnswer:"
    )
    resp = infer(prompt, system=system)
    return {"answer": resp.text, "provider": resp.provider}


def suggest_pipeline_plan(columns_dtypes: dict) -> dict:
    resp = infer(
        prompt_library.pipeline_plan_prompt(columns_dtypes),
        system=prompt_library.PIPELINE_PLAN_SYSTEM_PROMPT,
    )
    return {"plan": resp.text, "provider": resp.provider}
