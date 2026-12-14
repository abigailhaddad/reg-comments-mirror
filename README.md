# reg-comments-mirror

A small mirror of the regulations.gov data that a weekly comment-count digest needs, kept in a Hugging Face dataset and refreshed from the regulations.gov v4 API. Unofficial; not affiliated with regulations.gov.

The mirror holds three tables with fixed column names:

| file | columns |
|---|---|
| `comments.parquet` | `comment_id, docket_id, agency_code, posted_date` (no comment text) |
| `dockets.parquet` | `docket_id, title, docket_type, abstract` |
| `documents.parquet` | `docket_id, comment_end_date` |

Dates are ISO strings as returned by the API (for example `2026-11-01T04:00:00Z`). The history was loaded earlier and is being checked against the API, month by month, by the repair job below; everything the API returns from now on is added by the weekly refresh.

`not_in_api.parquet` (an extra file the digest does not read) lists rows in `comments.parquet` that were re-checked against the API and not returned by its comments list: `comment_id, docket_id, agency_code, month, posted_date, api_detail_status`. These are rows whose records no longer exist at regulations.gov, or that could not be confirmed. `api_detail_status = api_record_404` means a request for that single record returned 404; `unsampled; case sample a/b` means the row itself was not requested and `a` of `b` sampled rows from the same agency and month returned 404. The rows are kept in `comments.parquet` (not deleted); filter them out by `comment_id` if you only want records that still exist.

## Workflows

- **`repair.yml`**: resumable history repair. State (progress, API count cache, results pulled but not yet applied) is stored in the dataset repo under `state/`, so runs can be chained on ephemeral runners. Each run pulls API id lists for the agency-months where the mirror and the API disagree (newest two-year span first, biggest difference first), at no more than 850 requests an hour. When a whole span is pulled it adds missing ids, takes the API's value where a record's date or agency differs, flags rows the API no longer returns, validates the result against fresh API totals, and uploads one checkpoint commit. A span that fails validation is not uploaded, and the run fails. The workflow starts itself again while work remains (cron every 6 hours as a fallback) and does nothing once the queue is empty.

  What the repair leaves alone: an agency-month where the mirror is short of the API by fewer than 25 comments (`--min-gap`) is not pulled, because those months cost a large share of the API calls for a small share of the missing comments; the validation is told to expect them. Where the mirror has extra rows, the month is always repaired and the rows are flagged, not deleted. On 2026-12-14 the run log listed 2,974 skipped agency-months (15,416 comments short in total), and the repair queue was empty. Each run prints the current figure on its first lines. So an empty queue does not mean the mirror matches the API: it means every agency-month outside that group has been checked and applied. A tranche that was already checkpointed is checkpointed again, under a tag ending `_r<run>`, if later pulls land in it.
- **`refresh.yml`**: weekly refresh. Re-pulls the trailing 14 days from the API, refreshes dockets and documents, and uploads one commit. It fails if the newest `posted_date` is more than 3 days old, if a per-day API total disagrees with the ids collected, if ids are duplicated, or if the row count falls.

Both share one concurrency group so they never run at the same time. Because a group keeps only one pending run, the repair workflow does not restart itself while a refresh is queued or running; the refresh starts the repair workflow again when it finishes, and the repair cron is a further fallback.

## Setup

Repository secrets (names only): `REGULATIONS_GOV_API_KEY`, `HF_TOKEN` (write access to the dataset). Repository variable: `MIRROR_REPO` (the dataset id, `user/dataset`). Nothing else is needed; the API key is sent in a header and is never printed or written.

## Notes on the data

- The API filters `postedDate` by Eastern date and older records are stamped at midnight UTC, so a record can count in the previous month. Windows are therefore compared by comment id, not by count.
- The comments list has no docket id; `docket_id` is the comment id minus its trailing number when that prefix is a known docket, and otherwise comes from the comment's own record.
- Comments are posted with a delay, so counts for a recent week can grow later; the weekly refresh re-pulls the trailing days.

## Scripts

`scripts/regapi.py` (API client with back-off and pacing), `scripts/update_from_api.py` and `scripts/update_dockets.py` (incremental update), `scripts/refresh.py`, `scripts/repair.py`, `scripts/gap_apply.py`, `scripts/gap_validate.py` (repair steps), `scripts/publish_hf.py` (single-commit upload with read-back check), `scripts/gap_common.py` (call cache).

## License

MIT (see `LICENSE`).
