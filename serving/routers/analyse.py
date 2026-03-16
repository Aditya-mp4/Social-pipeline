"""
Router: /analyse
On-demand Claude analysis of any text submitted via POST.
Useful for testing the AI layer without going through the pipeline.
"""

import json
import anthropic
from fastapi import APIRouter, HTTPException

from ..schemas import AnalyseRequest, AnalyseResponse

router = APIRouter()
client = anthropic.Anthropic()

SYSTEM_PROMPT = """You are a social media analytics engine.
Analyse the given text and return a single JSON object with exactly these keys:
- sentiment:       "positive" | "negative" | "neutral" | "mixed"
- sentiment_score: float -1.0 to 1.0
- summary:         string, max 15 words
- topics:          array of 1-3 lowercase topic strings
- is_question:     boolean
- toxicity_flag:   boolean

Return ONLY the JSON object. No markdown, no explanation."""


@router.post("", response_model=AnalyseResponse)
async def analyse_text(request: AnalyseRequest):
    """
    Analyse any text on-demand using Claude.
    Returns sentiment, summary, topics, and toxicity flag.
    """
    try:
        message = client.messages.create(
            model="claude-sonnet-4-20250514",
            max_tokens=256,
            system=SYSTEM_PROMPT,
            messages=[{"role": "user", "content": request.text}],
        )
    except anthropic.APIError as e:
        raise HTTPException(status_code=502, detail=f"Claude API error: {e}")

    raw = message.content[0].text.strip()
    if raw.startswith("```"):
        raw = raw.split("\n", 1)[-1].rsplit("```", 1)[0].strip()

    try:
        result = json.loads(raw)
    except json.JSONDecodeError:
        raise HTTPException(
            status_code=500,
            detail="Claude returned malformed JSON. Try again."
        )

    return AnalyseResponse(
        sentiment=result["sentiment"],
        sentiment_score=result["sentiment_score"],
        summary=result["summary"],
        topics=result["topics"],
        is_question=result["is_question"],
        toxicity_flag=result["toxicity_flag"],
        model_used=message.model,
    )
