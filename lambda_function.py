"""
FinSight-Unified-Ingestion
Trigger: S3 ObjectCreated on incoming/

Flow:  A metadata -> B file validation -> C schema drift -> D row-level DQ -> E audit -> Slack
"""
import os, io, csv, re, json, time, random, logging, urllib.request
from decimal import Decimal
from datetime import datetime, timezone
from urllib.parse import unquote_plus
import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

s3 = boto3.client("s3")
table = boto3.resource("dynamodb").Table(os.environ.get("TABLE_NAME", "finsight-unified-audit"))
SLACK_URL = os.environ.get("SLACK_WEBHOOK_URL", "")

MAPPING_KEY = "config/schema_mapping.json"
MASTER_KEY = "config/schema_master.json"

VALID_REGIONS = {"Asia", "EMEA", "NA", "LATAM"}
REGION_ALIASES = {"north america": "NA", "na": "NA", "asia": "Asia", "emea": "EMEA", "latam": "LATAM"}
REGION_CURRENCY = {"Asia": "INR", "EMEA": "EUR", "NA": "USD", "LATAM": "BRL"}


# ================= helpers =================
def clean(v):
    return (v or "").strip()


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def load_json(bucket, key):
    obj = s3.get_object(Bucket=bucket, Key=key)
    return json.loads(obj["Body"].read().decode("utf-8")), obj["ETag"]


def parse_filename(file_name):
    """Step A: transactions_<region>_<YYYY-MM-DD>.csv -> (canonical region | None, date | None)"""
    m = re.match(r"^transactions_([A-Za-z ]+)_(\d{4}-\d{2}-\d{2})", file_name, re.IGNORECASE)
    if not m:
        return None, None
    return REGION_ALIASES.get(m.group(1).strip().lower()), m.group(2)


def put_marker(bucket, prefix):
    s3.put_object(Bucket=bucket, Key=prefix, Body=b"")


def write_csv(bucket, prefix, file_name, fieldnames, rows):
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=fieldnames, extrasaction="ignore")
    w.writeheader()
    w.writerows(rows)
    put_marker(bucket, prefix)
    s3.put_object(Bucket=bucket, Key=prefix + file_name,
                  Body=buf.getvalue().encode("utf-8"), ContentType="text/csv")
    return f"s3://{bucket}/{prefix}{file_name}"


def infer_type(col, rows):
    vals = [clean(r.get(col)) for r in rows if clean(r.get(col))]
    if not vals:
        return "string"
    try:
        for v in vals:
            float(v)
        return "float"
    except ValueError:
        return "string"


# ================= Step C helper: schema evolution =================
def evolve_schema(bucket, incoming_cols, rows):
    """Returns (new_cols_added_by_this_call, current_version). Safe under concurrency:
    the master file is written with IfMatch=<ETag>, so a stale writer is rejected and retries."""
    for _ in range(6):
        master, etag = load_json(bucket, MASTER_KEY)
        current = master["current_version"]
        cur_def = master["versions"][current]
        known = [c["name"] for c in cur_def["expected_columns"]]
        new_cols = [c for c in incoming_cols if c not in known]
        if not new_cols:
            return [], current

        next_key = f"v{int(current.lstrip('v')) + 1}"
        master["versions"][next_key] = {
            "version": float(next_key.lstrip("v")),
            "primary_key": cur_def["primary_key"],
            "expected_columns": cur_def["expected_columns"]
                + [{"name": c, "type": infer_type(c, rows)} for c in new_cols],
        }
        master["current_version"] = next_key
        try:
            s3.put_object(Bucket=bucket, Key=MASTER_KEY,
                          Body=json.dumps(master, indent=4).encode("utf-8"),
                          ContentType="application/json", IfMatch=etag)
            return new_cols, next_key
        except ClientError as e:
            if e.response["Error"]["Code"] in ("PreconditionFailed", "ConditionalRequestConflict"):
                time.sleep(random.uniform(0.1, 0.5))
                continue
            raise
    raise RuntimeError("Could not update schema_master.json after retries")


# ================= Step D helper: row validation =================
def validate_row(row):
    errors, out = [], dict(row)

    if not clean(row.get("transaction_id")):
        errors.append("Missing transaction_id")

    region = REGION_ALIASES.get(clean(row.get("region")).lower(), clean(row.get("region")))
    region_ok = region in VALID_REGIONS
    if region_ok:
        out["region"] = region
    else:
        errors.append("Invalid Region")

    try:
        if float(clean(row.get("transaction_amount"))) <= 0:
            errors.append("Negative or Zero Amount")
    except ValueError:
        errors.append("Non-numeric Amount")

    currency = clean(row.get("currency")).upper()
    if region_ok:
        if currency != REGION_CURRENCY[region]:
            errors.append(f"Currency Mismatch (expected {REGION_CURRENCY[region]}, got {currency or 'empty'})")
        else:
            out["currency"] = currency

    return out, errors


# ================= Step E + Slack =================
def build_audit(file_name, region, file_date, source_path, processed_path, row_rejected_path,
                file_failed_path, file_status, final_status, failed_reason, schema_version,
                drift_events, total, valid, invalid):
    score = round(valid / total * 100, 2) if total else 0
    return {
        "file_name": file_name,                       # PK
        "region": region,                             # asia | emea | na | latam | unknown
        "file_date": file_date,
        "source_path": source_path,
        "processed_path": processed_path,
        "row_rejected_path": row_rejected_path,
        "file_failed_path": file_failed_path,
        "file_status": file_status,                   # Validated | Failed
        "final_status": final_status,                 # FILE_FAILED | PROCESSED_SUCCESS | PROCESSED_WITH_REJECTIONS
        "processed_timestamp": now_iso(),
        "failed_reason": failed_reason,               # NOT_CSV | EMPTY_FILE | HEADER_ONLY | None
        "schema_version": schema_version,
        "drift_events": drift_events,
        "total_records": total,
        "valid_records": valid,
        "invalid_records": invalid,
        "dq_score": Decimal(str(score)),              # DynamoDB does not accept float
    }


def build_slack_text(item):
    icon = {"PROCESSED_SUCCESS": "✅", "PROCESSED_WITH_REJECTIONS": "⚠️", "FILE_FAILED": "❌"}.get(
        item["final_status"], "ℹ️")
    drift = ", ".join(item["drift_events"]) if item.get("drift_events") else "none"
    lines = [
        f"{icon} *FinSight ingestion: {item['final_status']}*",
        f"*File:* {item['file_name']}",
        f"*Region:* {item['region']} | *File date:* {item['file_date']}",
        f"*File status:* {item['file_status']}",
        f"*Records:* Total {item['total_records']} | Valid {item['valid_records']} | "
        f"Invalid {item['invalid_records']} | DQ Score {float(item['dq_score']):g}%",
        f"*Schema version:* {item.get('schema_version') or 'n/a'} | *Drift events:* {drift}",
    ]
    if item.get("failed_reason"):
        lines.append(f"*Failed reason:* {item['failed_reason']}")
    for label, field in (("Processed", "processed_path"),
                         ("Rejected rows", "row_rejected_path"),
                         ("Failed file", "file_failed_path")):
        if item.get(field):
            lines.append(f"*{label}:* {item[field]}")
    lines.append(f"*Time:* {item['processed_timestamp']}")
    return "\n".join(lines)


def send_slack(text):
    if not SLACK_URL:
        logger.warning("SLACK_WEBHOOK_URL not set, skipping alert")
        return
    req = urllib.request.Request(SLACK_URL, data=json.dumps({"text": text}).encode("utf-8"),
                                 headers={"Content-Type": "application/json"})
    urllib.request.urlopen(req, timeout=10).read()


# ================= main =================
def process_file(bucket, key, file_name, region, parsed_date, file_date):
    source_path = f"s3://{bucket}/{key}"
    region_label = (region or "unknown").lower()

    def file_failed(reason):
        prefix = f"quarantine/file_failed/dt={file_date}/"
        put_marker(bucket, prefix)
        s3.copy_object(Bucket=bucket, Key=prefix + file_name, CopySource={"Bucket": bucket, "Key": key})
        s3.delete_object(Bucket=bucket, Key=key)
        return build_audit(file_name, region_label, file_date, source_path,
                           None, None, f"s3://{bucket}/{prefix}{file_name}",
                           "Failed", "FILE_FAILED", reason, None, [], 0, 0, 0)

    # ---------- Step B: file-level validation ----------
    if not file_name.lower().endswith(".csv"):
        return file_failed("NOT_CSV")

    raw = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8-sig", errors="replace")
    all_rows = [r for r in csv.reader(io.StringIO(raw)) if any(c.strip() for c in r)]
    if not all_rows:
        return file_failed("EMPTY_FILE")
    if len(all_rows) == 1:
        return file_failed("HEADER_ONLY")

    # ---------- Step C: schema drift ----------
    drift_events = []

    def add_event(name):
        if name not in drift_events:
            drift_events.append(name)

    original = [h.strip().lower() for h in all_rows[0]]
    mapping, _ = load_json(bucket, MAPPING_KEY)
    mapping = {k.strip().lower(): v for k, v in mapping.items()}
    fieldnames = [mapping.get(h, h) for h in original]
    for old, new in zip(original, fieldnames):
        if old != new:
            add_event("column_renamed")
            logger.info("%s: renamed %s -> %s", file_name, old, new)

    n = len(fieldnames)
    rows = [dict(zip(fieldnames, (r + [""] * n)[:n])) for r in all_rows[1:]]

    inferred = {}
    if "region" not in fieldnames and region:
        inferred["region"] = region
    if "transaction_date" not in fieldnames and parsed_date:
        inferred["transaction_date"] = parsed_date
    for col, val in inferred.items():
        fieldnames.append(col)
        add_event("missing_column_inferred")
        logger.info("%s: inferred %s = %s", file_name, col, val)
    for r in rows:
        r.update(inferred)

    new_cols, schema_version = evolve_schema(bucket, fieldnames, rows)
    if new_cols:
        add_event("schema_change_new_column")
        logger.info("%s: new columns %s, schema now %s", file_name, new_cols, schema_version)

    # ---------- Step D: row-level DQ ----------
    valid_rows, invalid_rows = [], []
    for row in rows:
        cleaned, errors = validate_row(row)
        if errors:
            bad = dict(row)
            bad["error_reason"] = "; ".join(errors)
            invalid_rows.append(bad)
        else:
            valid_rows.append(cleaned)

    processed_path = rejected_path = None
    if valid_rows:
        processed_path = write_csv(bucket, f"processed/dt={file_date}/{region_label}/",
                                   file_name, fieldnames, valid_rows)
    if invalid_rows:
        rejected_path = write_csv(bucket, f"quarantine/row_rejected/dt={file_date}/",
                                  file_name, fieldnames + ["error_reason"], invalid_rows)

    final_status = "PROCESSED_WITH_REJECTIONS" if invalid_rows else "PROCESSED_SUCCESS"
    return build_audit(file_name, region_label, file_date, source_path,
                       processed_path, rejected_path, None,
                       "Validated", final_status, None, schema_version, drift_events,
                       len(rows), len(valid_rows), len(invalid_rows))


def lambda_handler(event, context):
    for rec in event["Records"]:
        bucket = rec["s3"]["bucket"]["name"]
        key = unquote_plus(rec["s3"]["object"]["key"])
        if not key.startswith("incoming/") or key.endswith("/"):
            continue

        file_name = key.split("/")[-1]
        # ---------- Step A: metadata ----------
        region, parsed_date = parse_filename(file_name)
        file_date = parsed_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")

        try:
            audit = process_file(bucket, key, file_name, region, parsed_date, file_date)
        except Exception as e:
            logger.exception("Processing error")
            audit = build_audit(file_name, (region or "unknown").lower(), file_date,
                                f"s3://{bucket}/{key}", None, None, None,
                                "Failed", "FILE_FAILED", f"PROCESSING_ERROR: {str(e)[:150]}",
                                None, [], 0, 0, 0)

        # ---------- Step E: unified audit ----------
        table.put_item(Item=audit)

        # ---------- Slack, built from the stored audit record ----------
        try:
            stored = table.get_item(Key={"file_name": file_name}, ConsistentRead=True)["Item"]
            send_slack(build_slack_text(stored))
        except Exception:
            logger.exception("Slack notification failed")   # never fail the pipeline over an alert

    return {"statusCode": 200}
