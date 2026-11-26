# GitLab MR Comment Bot

Use these files in a local OpenHands Agent Canvas script automation triggered by a signed GitLab `note` webhook:

1. Set `GITLAB_API_URL`, `ALLOWED_PROJECT_PATH`, and `BOT_USERNAME` at the top of [`main.py`](main.py). Enter the username **without** `@` and store `GITLAB_TOKEN` in OpenHands Secrets.
2. Replace `@project_4321_bot_1234` in [`filter.jmespath`](filter.jmespath) with the **same username, including `@`**, and paste the expression into the Canvas event filter.

Update both places when the bot username changes. Canvas uses a case-insensitive text match to skip unrelated comments; the script still checks whether the bot is actually mentioned before starting the agent.
