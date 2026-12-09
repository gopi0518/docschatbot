import hashlib
import json
import os
import tempfile

from confluent_kafka import Producer
from flask import g, jsonify, request
from langchain_community.document_loaders import PyPDFLoader


DOCUMENT_TOPIC = "source_docs_v2"
KAFKA_DELIVERY_TIMEOUT_SECONDS = 30


class DocumentPublishError(RuntimeError):
    pass


def canonical_json(value):
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def sha256_hex(value):
    return hashlib.sha256(value).hexdigest()


def create_document_producer():
    # This producer sends JSON bytes. The chat producer can keep its Avro setup.
    config = producer_conf.copy()
    config.pop("key.serializer", None)
    config.pop("value.serializer", None)
    config["enable.idempotence"] = True
    config["acks"] = "all"
    return Producer(config)


def publish_and_confirm(producer, doc_id, event):
    delivery_results = []

    def on_delivery(error, _message):
        delivery_results.append(error)

    try:
        producer.produce(
            topic=DOCUMENT_TOPIC,
            key=doc_id.encode("utf-8"),
            value=canonical_json(event),
            on_delivery=on_delivery,
        )
        pending = producer.flush(KAFKA_DELIVERY_TIMEOUT_SECONDS)
    except (BufferError, RuntimeError) as exc:
        raise DocumentPublishError("Kafka rejected the document event") from exc

    if pending or not delivery_results:
        raise DocumentPublishError("Kafka delivery could not be confirmed")

    if delivery_results[0] is not None:
        raise DocumentPublishError(str(delivery_results[0]))


def publish_document_revision(
    producer,
    *,
    tenant_id,
    document_id,
    source_revision,
    embedding_model_version,
    pages,
):
    """Publish one manifest declaration followed by all chunks for a revision."""
    doc_id = sha256_hex(canonical_json([tenant_id, document_id]))
    chunks = []

    for position, page in enumerate(pages):
        text = page.page_content
        if not text.strip():
            continue

        chunk_id = sha256_hex(canonical_json([
            doc_id,
            source_revision,
            position,
            embedding_model_version,
        ]))
        chunks.append({
            "chunk_id": chunk_id,
            "page": page.metadata.get("page"),
            "text": text,
            "content_hash": sha256_hex(text.encode("utf-8")),
        })

    if not chunks:
        raise ValueError("The PDF contains no extractable text")

    manifest = {
        "doc_id": doc_id,
        "source_revision": source_revision,
        "embedding_model_version": embedding_model_version,
        "chunks": [
            {
                "chunk_id": chunk["chunk_id"],
                "content_hash": chunk["content_hash"],
            }
            for chunk in chunks
        ],
    }

    metadata = {
        "tenant_id": tenant_id,
        "doc_id": doc_id,
        "source_revision": source_revision,
        "embedding_model_version": embedding_model_version,
        "manifest_hash": sha256_hex(canonical_json(manifest)),
    }

    publish_and_confirm(producer, doc_id, {
        **metadata,
        "event_type": "revision_declared",
        "manifest": manifest,
    })

    for chunk in chunks:
        publish_and_confirm(producer, doc_id, {
            **metadata,
            **chunk,
            "event_type": "chunk",
        })

    return doc_id


@app.route("/jobportal/uploaddoc", methods=["POST"])
def upload_doc():
    principal = getattr(g, "principal", None)
    tenant_id = getattr(principal, "tenant_id", None)
    if not tenant_id:
        return jsonify(error="Authentication required"), 401

    file = request.files.get("file")
    document_id = request.form.get("document_id", "").strip()
    source_revision = request.form.get("source_revision", type=int)

    if not file or not file.filename.lower().endswith(".pdf"):
        return jsonify(error="Provide a PDF in the file field"), 400

    if not document_id or source_revision is None or source_revision < 1:
        return jsonify(
            error="Provide document_id and a positive source_revision"
        ), 400

    embedding_model_version = os.environ.get("EMBEDDING_MODEL_VERSION")
    if not embedding_model_version:
        return jsonify(error="Embedding model version is not configured"), 503

    with tempfile.TemporaryDirectory() as directory:
        pdf_path = os.path.join(directory, "upload.pdf")
        file.save(pdf_path)
        try:
            pages = PyPDFLoader(pdf_path).load_and_split()
        except Exception:
            app.logger.exception("Could not read uploaded PDF")
            return jsonify(error="Could not read uploaded PDF"), 422

    try:
        doc_id = publish_document_revision(
            create_document_producer(),
            tenant_id=str(tenant_id),
            document_id=document_id,
            source_revision=source_revision,
            embedding_model_version=embedding_model_version,
            pages=pages,
        )
    except ValueError as exc:
        return jsonify(error=str(exc)), 422
    except DocumentPublishError:
        app.logger.exception("Document revision publication failed")
        return jsonify(
            error="Upload delivery could not be confirmed",
            document_id=document_id,
            source_revision=source_revision,
        ), 503

    return jsonify(
        doc_id=doc_id,
        source_revision=source_revision,
        status="queued",
    ), 202