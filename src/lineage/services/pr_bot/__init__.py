"""PR bot service in warn/block mode with dispute feedback and fail-open behavior (WP-33)."""
from __future__ import annotations

from .bot import (
    evaluate_pr,
    post_impact_comment,
    replay_change_corpus,
    run_pr_check,
)
from .dispute import (
    handle_dispute,
    submit_feedback,
)
from .formatter import (
    format_impact_comment,
    format_unavailable_comment,
)
from .twin import (
    GitHubPRTwin,
    PRCommentProvider,
)

__all__ = [
    "GitHubPRTwin",
    "PRCommentProvider",
    "evaluate_pr",
    "format_impact_comment",
    "format_unavailable_comment",
    "handle_dispute",
    "post_impact_comment",
    "replay_change_corpus",
    "run_pr_check",
    "submit_feedback",
]
