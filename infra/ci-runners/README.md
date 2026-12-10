# AppFactory CI runners on node20

GARM creates one Docker runner per job and connects to GitHub over outbound HTTPS. Both workflows use the organization scale set `AppFactory-node20-ci` in the `AppFactory-ci` runner group. Give that group access to the AppFactory repository. Apply the team's PR trust policy and restrict existing deploy runner groups to the workflows that need them.

## Prepare node20

1. Install the [Docker provider v0.2.12 binary](https://github.com/TzuH-Hsu/garm-provider-docker/releases/tag/v0.2.12) for Linux amd64 on node20. Verify the release checksum and set the file executable.
2. Copy `garm.example.toml` and `docker-provider.example.toml` to protected files outside the checkout. Generate the JWT secret with `openssl rand -base64 48` and the separate 32-character SQLite passphrase with `openssl rand -base64 24`. Back up the passphrase with the GARM data volume.
3. Build and push the runner image. Use a versioned tag and record the resulting repository digest.

   ```bash
   docker build --platform linux/amd64 -f runner.Dockerfile -t "$RUNNER_IMAGE_TAG" .
   docker push "$RUNNER_IMAGE_TAG"
   ```

   Put the repository digest in `runner_image`. If the registry requires login, pre-pull that digest with authorized registry credentials into the Docker daemon on node20. The provider's pull request does not carry the credentials from `docker login`.

4. Configure the host firewall for the provider's per-runner networks. Allow outbound GitHub and dependency access and deny reachability to the stand and GARM's administration API. Check the 4 GiB example memory limit against two simultaneous Backend tests and the available host resources. CPU, PID and disk budgets require host controls.
5. Export the absolute file paths `GARM_CONFIG_FILE`, `GARM_PROVIDER_CONFIG_FILE`, `GARM_DOCKER_PROVIDER_BINARY` and `GARM_APP_KEY_FILE`. Store the organization's GitHub App key outside the checkout and grant the app write access to organization self-hosted runners.

## Start and register

Run from this directory. The admin API and runner bootstrap callbacks use loopback inside the controller. Separate Docker volumes retain the CLI profile and GARM's SQLite state across container replacements.

```bash
docker compose config --quiet
docker compose up -d garm

garm() { docker compose exec garm /bin/garm-cli "$@"; }

garm init --name node20 --url http://127.0.0.1:9997 \
  --metadata-url http://127.0.0.1:9997/api/v1/metadata \
  --callback-url http://127.0.0.1:9997/api/v1/callbacks

garm github credentials add --name AppFactory-ci --description "AppFactory CI runners" \
  --endpoint github.com --auth-type app --app-id "$GARM_APP_ID" \
  --app-installation-id "$GARM_APP_INSTALLATION_ID" --private-key-path /run/secrets/garm-app.pem

garm org add --name Industrial-AI-Research-Lab --credentials AppFactory-ci --random-webhook-secret

garm scaleset add --org Industrial-AI-Research-Lab --endpoint github.com \
  --name AppFactory-node20-ci --runner-group AppFactory-ci --provider-name docker_local \
  --image unused --flavor unused --runner-install-template github_linux \
  --os-type linux --os-arch amd64 --min-idle-runners 0 --max-runners 2 --enabled
```

The provider reads the runner image from its TOML configuration. The scale set controls the limit.

## Verify on node20

1. Confirm the scale set is visible in GitHub and shows no idle runners. Dispatch `Docs link check` from the migration branch and verify the runner name, logs and conclusion in GitHub.
2. Dispatch `Backend tests` from two different refs so that the existing per-ref concurrency rule allows both runs. Verify each gets a different runner and both finish successfully. Confirm a third job waits until a slot is free.
3. Cancel a running backend job, check the cancelled conclusion and confirm its runner, network and volumes are removed. Retry the run and verify it gets a clean runner. Run a branch with a deliberately failing test and verify the job reports failure.
4. Restart the controller with a job waiting and check that the job runs when the controller reconnects. Confirm an empty queue returns to zero runners. Check from a runner that GitHub and dependency downloads work and that the stand and controller API are unreachable.
5. Record the Actions run URLs and compare GitHub-hosted job minutes for the migrated workflows over comparable periods.

## Operate and roll back

Use GitHub Actions for workflow status and `docker compose logs garm` for controller diagnostics. Before replacing GARM or the provider, pause provisioning by disabling the scale set and finish active jobs. Confirm this sequence with an active job before the first rollout. Keep the data volume and its passphrase when recreating the controller. After re-enabling the set, check that the queue advances and resources from completed jobs are gone.

For a workflow rollback, revert its complete migration commit and trigger a new run on the reverted ref. Backend tests must revert both runner routing and MongoDB startup together.
