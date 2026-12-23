"""PII masking applied to API responses unless the caller holds the `pii:read` permission."""

from __future__ import annotations


def mask_email(value: str | None) -> str | None:
    if not value or "@" not in value:
        return value
    local, domain = value.split("@", 1)
    return f"{local[:1]}***@{domain}"


def mask_phone(value: str | None) -> str | None:
    return None if not value else f"{value[:3]}{'*' * max(0, len(value) - 6)}{value[-3:]}"


def mask_dob(value) -> str | None:
    """Keep only the birth year."""
    return None if value is None else f"{value.year}-**-**"


def mask_account_no(value: str | None) -> str | None:
    return None if not value else f"{'*' * max(0, len(value) - 4)}{value[-4:]}"


def customer_row(row: dict, reveal: bool) -> dict:
    out = dict(row)
    dob = row["date_of_birth"]
    if reveal:
        out["date_of_birth"] = dob.isoformat() if dob else None
    else:
        out["date_of_birth"] = mask_dob(dob)
        out["email"], out["phone"] = mask_email(row["email"]), mask_phone(row["phone"])
    return out


def payment_row(row: dict, reveal: bool) -> dict:
    return row if reveal else {**row, "beneficiary_account": mask_account_no(row["beneficiary_account"])}
