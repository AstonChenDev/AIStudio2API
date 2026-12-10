# AIStudio2API fork workflow

## Branches and upstream updates

- `origin` is `AstonChenDev/AIStudio2API`. `upstream` is `Mag1cFall/AIStudio2API`.
- Keep the fork's `main` synchronized with upstream `main`.
- `codex/aston-dev` is the fork's integration branch. The no-queue feature entered this branch at `6338e04`.
- Start each new feature or fix from the latest `origin/codex/aston-dev` in a separate branch. Verify it and merge it back into `codex/aston-dev`.
- When updating upstream, synchronize the fork's `main` first. Merge it into `codex/aston-dev`, resolve conflicts there, and retest the fork's features, including HTTP 503 when no account slot is available in no-queue mode.

## Production deployments

- Release AIStudio2API to production from `AstonChenDev/AIStudio2API`, ref `refs/heads/codex/aston-dev`. Use the production host's `/opt/aistudio2api/deploy-aston-dev.sh` for deployment requests.
- Fetch the branch, verify the intended commit, and pin the image to that commit. Stamp the image with the newest upstream release tag contained in the deployed commit and the full fork commit SHA. Keep the preceding image and Compose configuration for rollback.
- Preserve production configuration and runtime data. Validate HTTPS, the running revision, and generation after deployment.
