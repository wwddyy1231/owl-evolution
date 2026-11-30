"""Persisted, task-scoped, expiring candidate authorizations."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid5

from owl.evolution.persistence import AtomicStateCommitter, RepositoryUnitOfWork, SQLiteConfig

from .exceptions import AuthorizationError, CandidateNotFoundError
from .models import AuthorizationStatus, CandidateAuthorization


class CandidateAuthorizationService:
    def __init__(self, config: SQLiteConfig):
        self.config = config
        self.committer = AtomicStateCommitter(config)

    def issue(
        self,
        candidate_id: str,
        *,
        command_id: str,
        ttl_seconds: int | None = None,
    ) -> CandidateAuthorization:
        def load_candidate(uow: RepositoryUnitOfWork):
            candidate = uow.assignment.get_candidate(candidate_id)
            candidate_set = (
                uow.assignment.get_candidate_set(candidate.candidate_set_id)
                if candidate is not None
                else None
            )
            return candidate, candidate_set

        candidate, candidate_set = RepositoryUnitOfWork.execute(
            self.config, load_candidate, write=False
        )
        if candidate is None or candidate_set is None:
            raise CandidateNotFoundError(f"candidate {candidate_id} is missing")
        policy = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.assignment.get_policy(
                candidate_set.ranking_policy_id,
                candidate_set.ranking_policy_version,
            ),
            write=False,
        )
        if policy is None:
            raise AuthorizationError("ranking policy is missing")
        now = datetime.now(timezone.utc)
        if candidate_id not in candidate_set.top_candidate_ids or not candidate.eligibility:
            raise AuthorizationError("candidate is outside the authorized Top-K set")
        if candidate_set.expires_at <= now:
            raise AuthorizationError("candidate set has expired")
        ttl = ttl_seconds or policy.authorization_ttl_seconds
        if ttl <= 0:
            raise ValueError("authorization TTL must be positive")
        expires_at = min(candidate_set.expires_at, now + timedelta(seconds=ttl))
        authorization = CandidateAuthorization(
            authorization_id=str(
                uuid5(UUID(command_id), f"candidate-authorization:v1:{candidate_id}")
            ),
            candidate_id=candidate.candidate_id,
            worker_id=candidate.worker_id,
            runtime_worker_id=candidate.runtime_worker_id,
            task_id=candidate.task_id,
            run_id=candidate.run_id,
            plan_id=candidate.plan_id,
            plan_version=candidate.plan_version,
            candidate_set_id=candidate.candidate_set_id,
            ranking_policy_id=candidate_set.ranking_policy_id,
            ranking_policy_version=candidate_set.ranking_policy_version,
            registry_version=candidate.registry_version,
            registry_watermark=candidate.registry_watermark,
            worker_spec_version=candidate.worker_spec_version,
            metrics_snapshot_id=candidate.metrics_snapshot_id,
            capacity_version=candidate.capacity_version,
            expires_at=expires_at,
            command_id=command_id,
            created_at=now,
        )
        payload = {
            "candidate_id": candidate_id,
            "candidate_set_id": candidate_set.candidate_set_id,
            "ttl_seconds": ttl,
        }

        def persist(uow: RepositoryUnitOfWork) -> dict:
            stored = uow.assignment.save_authorization(authorization)
            return {"authorization": stored.model_dump(mode="json")}

        result = self.committer.commit_assignment_command(
            command_id=command_id,
            operation_type="ISSUE_CANDIDATE_AUTHORIZATION",
            payload=payload,
            operation=persist,
        )
        return CandidateAuthorization.model_validate(result["authorization"])

    def get(self, authorization_id: str) -> CandidateAuthorization:
        value = RepositoryUnitOfWork.execute(
            self.config,
            lambda uow: uow.assignment.get_authorization(authorization_id),
            write=False,
        )
        if value is None:
            raise AuthorizationError(f"authorization {authorization_id} is missing")
        return value

    def revoke(self, authorization_id: str) -> CandidateAuthorization:
        now = datetime.now(timezone.utc)

        def operation(uow: RepositoryUnitOfWork):
            current = uow.assignment.get_authorization(authorization_id)
            if current is None:
                raise AuthorizationError("authorization is missing")
            if current.status is AuthorizationStatus.REVOKED:
                return current
            if current.status is not AuthorizationStatus.ISSUED:
                raise AuthorizationError(
                    f"cannot revoke {current.status.value} authorization"
                )
            changed = current.model_copy(
                update={"status": AuthorizationStatus.REVOKED, "revoked_at": now}
            )
            uow.assignment.update_authorization(changed, current.status.value)
            return changed

        return RepositoryUnitOfWork.execute(self.config, operation)
