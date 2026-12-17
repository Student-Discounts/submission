package org.studentdiscounts.submission.domain;

import java.util.Objects;
import java.util.Set;
import java.util.UUID;

public record SubmissionActor(UUID id, Set<ActorRole> roles, Set<UUID> organizationIds) {
  public SubmissionActor(UUID id, Set<ActorRole> roles) {
    this(id, roles, Set.of());
  }

  public SubmissionActor {
    Objects.requireNonNull(id, "id");
    roles = Set.copyOf(roles);
    organizationIds = Set.copyOf(organizationIds);
  }
}
