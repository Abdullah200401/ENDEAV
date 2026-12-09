
import asyncio

from typing import Annotated, Any, Dict, List, Optional, cast

from pydantic import Field, validate_call


class DataProcessor:
    """Process and validate scored records."""

    @validate_call
    def process_data(
        self,
        records: List[Dict[str, Any]],
        *,
        min_score: Annotated[float, Field(ge=0, le=1)] = 0.5,
        limit: Optional[int] = None,
    ) -> Optional[List[Dict[str, Any]]]:
        """Normalize, filter, sort and limit records."""

        processed: List[Dict[str, Any]] = []

        for record in records:

            # The input records are expected to contain a string name
            # and a numeric score, as specified by the lab.
            name = cast(str, record["name"])
            score = cast(float, record["score"])

            if score >= min_score:

                # Copy the dictionary to avoid modifying the input.
                new_record: Dict[str, Any] = dict(record)

                new_record["name"] = name.strip().lower()

                processed.append(new_record)

        # Sort by score in descending order.
        processed.sort(
            key=lambda record: cast(float, record["score"]),
            reverse=True,
        )

        # Apply limit if provided.
        if limit is not None:
            processed = processed[:limit]

        # Return None when no record qualifies.
        # None distinguishes no qualifying result from a list of results.
        if not processed:
            return None

        return processed

    async def aprocess_data(
        self,
        records: List[Dict[str, Any]],
        *,
        min_score: Annotated[float, Field(ge=0, le=1)] = 0.5,
        limit: Optional[int] = None,
    ) -> Optional[List[Dict[str, Any]]]:
        """Execute process_data in a worker thread."""

        return await asyncio.to_thread(
            self.process_data,
            records,
            min_score=min_score,
            limit=limit,
        )


# ============================================================
# EXPERIMENTS
# ============================================================

async def main() -> None:
    """Demonstrate synchronous and asynchronous processing."""

    processor = DataProcessor()

    records: List[Dict[str, Any]] = [
        {"name": " Abdullah?", "score": 0.9},
        {"name": " ALI ", "score": 0.4},
        {"name": " Hassan ", "score": 0.8},
        {"name": " Ahmed ", "score": 0.6},
    ]

    print("SYNCHRONOUS RESULT")

    result = processor.process_data(records)

    print(result)

    print("\nASYNCHRONOUS RESULT")

    async_result = await processor.aprocess_data(records)

    print(async_result)

    print("\nLIMITED RESULT")

    limited_result = processor.process_data(
        records,
        min_score=0.5,
        limit=2,
    )

    print(limited_result)

    print("\nNO QUALIFYING RECORDS")

    empty_result = processor.process_data(
        records,
        min_score=1.0,
    )

    print(empty_result)

    print("\nORIGINAL INPUT")

    print(records)


if __name__ == "__main__":
    asyncio.run(main())
