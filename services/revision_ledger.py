def activate_revision(ledger, event, visibility_proof):
    current = ledger.read_linearizable(event.doc_id)
    if current is None or current.deleted:
        return False
    if current.highest_revision != event.source_revision:
        return False
    if current.accepted_manifest_hash != event.manifest_hash:
        return False
    if not visibility_proof.matches(event):
        return False

    updated = replace(
        current,
        active_revision=event.source_revision,
        active_manifest_ref=event.manifest_ref,
        active_manifest_hash=event.manifest_hash,
        active_available=True,
    )
    return ledger.compare_and_set(
        event.doc_id, expected_mod_revision=current.mod_revision, value=updated
    )