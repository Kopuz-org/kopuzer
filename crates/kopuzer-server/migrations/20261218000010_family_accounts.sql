CREATE TABLE IF NOT EXISTS families (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    owner_user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS family_members (
    family_id UUID NOT NULL REFERENCES families(id) ON DELETE CASCADE,
    user_id UUID NOT NULL UNIQUE REFERENCES users(id) ON DELETE CASCADE,
    role SMALLINT NOT NULL,
    profile_name TEXT NOT NULL DEFAULT '',
    avatar_url TEXT NOT NULL DEFAULT '',
    share_locker BOOLEAN NOT NULL DEFAULT FALSE,
    joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (family_id, user_id)
);

CREATE INDEX IF NOT EXISTS idx_family_members_family_joined
    ON family_members (family_id, joined_at, user_id);

CREATE INDEX IF NOT EXISTS idx_family_members_family_shared
    ON family_members (family_id)
    WHERE share_locker;

CREATE TABLE IF NOT EXISTS family_invites (
    code TEXT PRIMARY KEY,
    family_id UUID NOT NULL REFERENCES families(id) ON DELETE CASCADE,
    created_by UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    role SMALLINT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    used_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_family_invites_family
    ON family_invites (family_id);

CREATE TABLE IF NOT EXISTS family_parental_controls (
    family_id UUID NOT NULL,
    user_id UUID NOT NULL,
    allow_explicit BOOLEAN NOT NULL DEFAULT TRUE,
    max_track_duration_ms BIGINT NOT NULL DEFAULT 0,
    allowed_start_minute_utc INTEGER NOT NULL DEFAULT 0,
    allowed_end_minute_utc INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (family_id, user_id),
    FOREIGN KEY (family_id, user_id) REFERENCES family_members(family_id, user_id) ON DELETE CASCADE
);
