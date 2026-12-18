import csv
import io
import os
import uuid
from datetime import datetime, timedelta
from decimal import Decimal
from functools import wraps
from flask import (
    Flask, render_template, request, redirect, url_for,
    flash, jsonify, session, Response
)
import boto3
from botocore.exceptions import ClientError, NoCredentialsError
from dotenv import load_dotenv

load_dotenv()

app = Flask(__name__)
app.secret_key = os.environ.get("FLASK_SECRET_KEY", "medistock-royal-burgundy-secret")

# ---------------------------------------------------------------------------
# AWS Configuration (DynamoDB & SNS via Boto3)
# ---------------------------------------------------------------------------
AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "")

MEDICINES_TABLE_NAME = os.environ.get("DYNAMODB_MEDICINES_TABLE", "MediStock_Medicines")
ALERTS_TABLE_NAME = os.environ.get("DYNAMODB_ALERTS_TABLE", "MediStock_Alerts")
TRANSACTIONS_TABLE_NAME = os.environ.get("DYNAMODB_TRANSACTIONS_TABLE", "MediStock_Transactions")

DEMO_MODE = os.environ.get("DEMO_MODE", "true").lower() == "true"

_demo_medicines = {}
_demo_alerts = {}
_demo_transactions = {}
_seeded = False

CATEGORIES = [
    "Tablets", "Capsules", "Syrups", "Injections", "Antibiotics",
    "Painkillers", "Vitamins", "First Aid Supplies", "Medical Equipment", "Surgical Supplies"
]

SUPPLIERS_DATA = [
    {"id": "SUP-01", "name": "Apex Pharma Distributors", "contact": "+1 (555) 234-8910", "email": "orders@apexpharma.com", "pending_orders": 2, "last_order": "2026-12-10"},
    {"id": "SUP-02", "name": "MedCore Global Supplies", "contact": "+1 (555) 876-4321", "email": "supply@medcore.com", "pending_orders": 1, "last_order": "2026-12-14"},
    {"id": "SUP-03", "name": "VitaLife Healthcare", "contact": "+1 (555) 391-7722", "email": "sales@vitalife.io", "pending_orders": 0, "last_order": "2026-12-02"},
    {"id": "SUP-04", "name": "SurgicCare & Diagnostics", "contact": "+1 (555) 602-1188", "email": "dispatch@surgiccare.com", "pending_orders": 1, "last_order": "2026-12-16"},
]


def seed_initial_data():
    """Populate realistic sample inventory data if the store is empty."""
    global _seeded
    if _seeded or _demo_medicines:
        return
    _seeded = True

    samples = [
        ("Paracetamol 500 mg", "Acetaminophen", "Painkillers", "GSK Pharma", "BCH-1001", "Apex Pharma Distributors", 18.00, 32.00, 450, 50, "2025-06-01", "2027-06-01", "Rack A-01"),
        ("Ibuprofen 400 mg", "Ibuprofen", "Painkillers", "Abbott", "BCH-1002", "Apex Pharma Distributors", 28.00, 48.00, 320, 40, "2025-05-15", "2027-05-15", "Rack A-02"),
        ("Aspirin 75 mg", "Acetylsalicylic Acid", "Tablets", "Bayer", "BCH-1003", "MedCore Global Supplies", 14.00, 26.00, 280, 40, "2025-04-10", "2027-04-10", "Rack A-03"),
        ("Cetirizine 10 mg", "Cetirizine HCl", "Tablets", "Cipla", "BCH-1004", "Apex Pharma Distributors", 15.00, 28.00, 190, 30, "2025-07-01", "2027-07-01", "Rack A-04"),
        ("Metformin 500 mg", "Metformin HCl", "Tablets", "Sun Pharma", "BCH-1005", "MedCore Global Supplies", 22.00, 42.00, 500, 60, "2025-03-20", "2027-03-20", "Rack B-01"),
        ("Amlodipine 5 mg", "Amlodipine Besylate", "Tablets", "Pfizer", "BCH-1006", "MedCore Global Supplies", 32.00, 58.00, 210, 35, "2025-08-01", "2027-08-01", "Rack B-02"),
        ("Pantoprazole 40 mg", "Pantoprazole Sodium", "Tablets", "Alkem", "BCH-1007", "Apex Pharma Distributors", 45.00, 82.00, 160, 30, "2025-09-01", "2027-09-01", "Rack B-03"),
        ("Atorvastatin 10 mg", "Atorvastatin Calcium", "Tablets", "Pfizer", "BCH-1008", "MedCore Global Supplies", 52.00, 95.00, 22, 30, "2025-02-01", "2027-02-01", "Rack B-04"),
        ("Losartan 50 mg", "Losartan Potassium", "Tablets", "Merck", "BCH-1009", "Apex Pharma Distributors", 38.00, 70.00, 140, 25, "2025-10-01", "2027-10-01", "Rack B-05"),
        ("Montelukast 10 mg", "Montelukast Sodium", "Tablets", "Cipla", "BCH-1010", "VitaLife Healthcare", 65.00, 115.00, 95, 25, "2025-11-01", "2027-11-01", "Rack B-06"),
        ("Amoxicillin 500 mg", "Amoxicillin Trihydrate", "Antibiotics", "GSK Pharma", "BCH-1011", "Apex Pharma Distributors", 75.00, 130.00, 18, 40, "2025-01-15", "2027-01-15", "Rack C-01"),
        ("Omeprazole 20 mg", "Omeprazole", "Capsules", "AstraZeneca", "BCH-1012", "MedCore Global Supplies", 36.00, 65.00, 240, 35, "2025-06-15", "2027-06-15", "Rack C-02"),
        ("Rabeprazole 20 mg", "Rabeprazole Sodium", "Capsules", "Eisai", "BCH-1013", "Apex Pharma Distributors", 42.00, 78.00, 130, 25, "2025-07-20", "2027-07-20", "Rack C-03"),
        ("Doxycycline 100 mg", "Doxycycline Hyclate", "Antibiotics", "Pfizer", "BCH-1014", "MedCore Global Supplies", 58.00, 105.00, 0, 25, "2025-04-01", "2027-04-01", "Rack C-04"),
        ("Cefixime 200 mg", "Cefixime Trihydrate", "Antibiotics", "Lupin", "BCH-1015", "Apex Pharma Distributors", 95.00, 165.00, 85, 20, "2025-05-01", "2027-05-01", "Rack C-05"),
        ("Fluconazole 150 mg", "Fluconazole", "Capsules", "Cipla", "BCH-1016", "VitaLife Healthcare", 62.00, 110.00, 60, 15, "2025-03-01", "2027-03-01", "Rack C-06"),
        ("Benadryl Cough Syrup", "Diphenhydramine", "Syrups", "Johnson & Johnson", "BCH-1017", "VitaLife Healthcare", 85.00, 145.00, 75, 20, "2025-08-10", "2027-01-05", "Shelf D-01"),
        ("Ascoril Syrup", "Terbutaline + Bromhexine", "Syrups", "Glenmark", "BCH-1018", "VitaLife Healthcare", 92.00, 158.00, 50, 15, "2025-09-10", "2027-09-10", "Shelf D-02"),
        ("Ambroxol Syrup", "Ambroxol HCl", "Syrups", "Sanofi", "BCH-1019", "Apex Pharma Distributors", 74.00, 128.00, 42, 15, "2025-06-20", "2027-06-20", "Shelf D-03"),
        ("Lactulose Syrup", "Lactulose Solution", "Syrups", "Abbott", "BCH-1020", "MedCore Global Supplies", 135.00, 225.00, 35, 10, "2025-07-05", "2027-07-05", "Shelf D-04"),
        ("ORS Solution", "Oral Rehydration Salts", "Syrups", "FDC", "BCH-1021", "VitaLife Healthcare", 16.00, 28.00, 300, 50, "2025-10-15", "2027-10-15", "Shelf D-05"),
        ("Insulin Injection", "Human Insulin", "Injections", "Novo Nordisk", "BCH-1022", "MedCore Global Supplies", 480.00, 750.00, 28, 15, "2025-11-01", "2027-01-02", "Cold Storage 1"),
        ("Vitamin B12 Injection", "Cyanocobalamin", "Injections", "Merck", "BCH-1023", "VitaLife Healthcare", 95.00, 165.00, 64, 15, "2025-05-01", "2027-05-01", "Cold Storage 2"),
        ("Diclofenac Injection", "Diclofenac Sodium", "Injections", "Novartis", "BCH-1024", "Apex Pharma Distributors", 45.00, 85.00, 90, 20, "2025-04-15", "2027-04-15", "Rack E-01"),
        ("Ceftriaxone Injection", "Ceftriaxone Sodium", "Injections", "Roche", "BCH-1025", "MedCore Global Supplies", 145.00, 240.00, 12, 20, "2025-02-10", "2026-12-01", "Rack E-02"),
        ("Ondansetron Injection", "Ondansetron HCl", "Injections", "GSK Pharma", "BCH-1026", "Apex Pharma Distributors", 55.00, 98.00, 55, 15, "2025-08-01", "2027-08-01", "Rack E-03"),
        ("Limcee Vitamin C", "Ascorbic Acid 500mg", "Vitamins", "Abbott", "BCH-1027", "VitaLife Healthcare", 22.00, 40.00, 400, 50, "2025-09-01", "2027-09-01", "Rack F-01"),
        ("Neurobion Forte", "Vitamin B Complex", "Vitamins", "Procter & Gamble", "BCH-1028", "VitaLife Healthcare", 35.00, 62.00, 260, 40, "2025-07-01", "2027-07-01", "Rack F-02"),
        ("Shelcal 500", "Calcium + Vitamin D3", "Vitamins", "Torrent", "BCH-1029", "VitaLife Healthcare", 68.00, 120.00, 180, 30, "2025-06-01", "2027-06-01", "Rack F-03"),
        ("Becosules", "B-Complex + Vitamin C", "Vitamins", "Pfizer", "BCH-1030", "VitaLife Healthcare", 32.00, 55.00, 220, 35, "2025-08-15", "2027-08-15", "Rack F-04"),
        ("Zincovit", "Multivitamin + Zinc", "Vitamins", "Apex Labs", "BCH-1031", "VitaLife Healthcare", 55.00, 98.00, 175, 30, "2025-10-01", "2027-10-01", "Rack F-05"),
        ("Sterile Gauze Bandage", "Cotton Gauze 4x4", "First Aid Supplies", "3M Healthcare", "BCH-1032", "SurgicCare & Diagnostics", 25.00, 48.00, 350, 50, "2025-01-01", "2028-01-01", "Cabinet G-01"),
        ("Digital Thermometer", "Infrared/Digital", "Medical Equipment", "Omron", "BCH-1033", "SurgicCare & Diagnostics", 320.00, 550.00, 40, 10, "2025-05-01", "2029-05-01", "Cabinet G-02"),
        ("Surgical Gloves (Box)", "Latex Sterile Gloves", "Surgical Supplies", "Ansell", "BCH-1034", "SurgicCare & Diagnostics", 240.00, 420.00, 110, 25, "2025-03-01", "2028-03-01", "Cabinet G-03"),
    ]

    now_str = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")
    for idx, s in enumerate(samples, start=1):
        med_id = f"MED-{100 + idx}"
        item = {
            "medicine_id": med_id,
            "name": s[0],
            "generic_name": s[1],
            "category": s[2],
            "manufacturer": s[3],
            "batch_number": s[4],
            "supplier": s[5],
            "purchase_price": s[6],
            "selling_price": s[7],
            "quantity": s[8],
            "min_threshold": s[9],
            "mfg_date": s[10],
            "expiry_date": s[11],
            "storage_location": s[12],
            "last_updated": now_str,
        }
        _demo_medicines[med_id] = item
        if s[8] <= s[9] or s[11] <= "2027-01-10":
            check_and_trigger_alerts(item)


def get_aws_clients():
    dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
    sns = boto3.client("sns", region_name=AWS_REGION)
    return dynamodb, sns


def decimal_to_native(obj):
    if isinstance(obj, list):
        return [decimal_to_native(i) for i in obj]
    if isinstance(obj, dict):
        return {k: decimal_to_native(v) for k, v in obj.items()}
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    return obj


# ---------------------------------------------------------------------------
# Role-Based Access Control (RBAC)
# ---------------------------------------------------------------------------
def get_current_role():
    return session.get("role", "Admin")


def role_required(*allowed_roles):
    def decorator(f):
        @wraps(f)
        def wrapper(*args, **kwargs):
            if get_current_role() not in allowed_roles:
                flash(f"Access denied: '{get_current_role()}' role cannot perform this action.", "error")
                return redirect(request.referrer or url_for("index"))
            return f(*args, **kwargs)
        return wrapper
    return decorator


@app.route("/switch-role/<role>")
def switch_role(role):
    if role in ("Admin", "Pharmacist", "Viewer"):
        session["role"] = role
        flash(f"Switched active role to {role}.", "success")
    return redirect(request.referrer or url_for("index"))


# ---------------------------------------------------------------------------
# Database & Notification Helpers
# ---------------------------------------------------------------------------
def fetch_all_medicines():
    seed_initial_data()
    if DEMO_MODE:
        return list(_demo_medicines.values())
    try:
        dynamodb, _ = get_aws_clients()
        table = dynamodb.Table(MEDICINES_TABLE_NAME)
        return decimal_to_native(table.scan().get("Items", []))
    except (NoCredentialsError, ClientError):
        return list(_demo_medicines.values())


def fetch_medicine(medicine_id):
    seed_initial_data()
    if DEMO_MODE:
        return _demo_medicines.get(medicine_id)
    try:
        dynamodb, _ = get_aws_clients()
        table = dynamodb.Table(MEDICINES_TABLE_NAME)
        item = table.get_item(Key={"medicine_id": medicine_id}).get("Item")
        return decimal_to_native(item) if item else None
    except (NoCredentialsError, ClientError):
        return _demo_medicines.get(medicine_id)


def save_medicine(item):
    if DEMO_MODE:
        _demo_medicines[item["medicine_id"]] = decimal_to_native(item)
        return
    try:
        dynamodb, _ = get_aws_clients()
        dynamodb.Table(MEDICINES_TABLE_NAME).put_item(Item=item)
    except (NoCredentialsError, ClientError):
        _demo_medicines[item["medicine_id"]] = decimal_to_native(item)


def delete_medicine_record(medicine_id):
    if DEMO_MODE:
        _demo_medicines.pop(medicine_id, None)
        return
    try:
        dynamodb, _ = get_aws_clients()
        dynamodb.Table(MEDICINES_TABLE_NAME).delete_item(Key={"medicine_id": medicine_id})
    except (NoCredentialsError, ClientError):
        _demo_medicines.pop(medicine_id, None)


def fetch_all_alerts():
    if DEMO_MODE:
        return sorted(_demo_alerts.values(), key=lambda x: x["created_at"], reverse=True)
    try:
        dynamodb, _ = get_aws_clients()
        items = decimal_to_native(dynamodb.Table(ALERTS_TABLE_NAME).scan().get("Items", []))
        return sorted(items, key=lambda x: x.get("created_at", ""), reverse=True)
    except (NoCredentialsError, ClientError):
        return sorted(_demo_alerts.values(), key=lambda x: x["created_at"], reverse=True)


def save_alert(alert):
    if DEMO_MODE:
        _demo_alerts[alert["alert_id"]] = alert
        return
    try:
        dynamodb, _ = get_aws_clients()
        dynamodb.Table(ALERTS_TABLE_NAME).put_item(Item=alert)
    except (NoCredentialsError, ClientError):
        _demo_alerts[alert["alert_id"]] = alert


def fetch_all_transactions():
    if DEMO_MODE:
        return sorted(_demo_transactions.values(), key=lambda x: x["timestamp"], reverse=True)
    try:
        dynamodb, _ = get_aws_clients()
        items = decimal_to_native(dynamodb.Table(TRANSACTIONS_TABLE_NAME).scan().get("Items", []))
        return sorted(items, key=lambda x: x.get("timestamp", ""), reverse=True)
    except (NoCredentialsError, ClientError):
        return sorted(_demo_transactions.values(), key=lambda x: x["timestamp"], reverse=True)


def log_transaction(medicine_id, medicine_name, action, quantity_change, notes=""):
    tx = {
        "transaction_id": f"TX-{uuid.uuid4().hex[:6].upper()}",
        "medicine_id": medicine_id,
        "medicine_name": medicine_name,
        "action": action,
        "quantity_change": int(quantity_change),
        "timestamp": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC"),
        "notes": notes,
    }
    if DEMO_MODE:
        _demo_transactions[tx["transaction_id"]] = tx
        return
    try:
        dynamodb, _ = get_aws_clients()
        dynamodb.Table(TRANSACTIONS_TABLE_NAME).put_item(Item=tx)
    except (NoCredentialsError, ClientError):
        _demo_transactions[tx["transaction_id"]] = tx


def send_sns_notification(subject, message):
    if DEMO_MODE or not SNS_TOPIC_ARN:
        return False
    try:
        _, sns = get_aws_clients()
        sns.publish(TopicArn=SNS_TOPIC_ARN, Subject=subject[:100], Message=message)
        return True
    except (NoCredentialsError, ClientError):
        return False


def check_and_trigger_alerts(medicine):
    qty = int(medicine["quantity"])
    threshold = int(medicine["min_threshold"])
    expiry_str = medicine["expiry_date"]
    now_str = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")

    if qty == 0:
        msg = f"OUT OF STOCK: {medicine['name']} (Batch: {medicine['batch_number']}) has 0 units."
        save_alert({
            "alert_id": f"ALT-{uuid.uuid4().hex[:6].upper()}",
            "medicine_id": medicine["medicine_id"],
            "medicine_name": medicine["name"],
            "alert_type": "OUT_OF_STOCK",
            "message": msg,
            "created_at": now_str,
            "status": "ACTIVE",
        })
        send_sns_notification(f"MediStock Out of Stock: {medicine['name']}", msg)
    elif qty <= threshold:
        msg = f"LOW STOCK: {medicine['name']} (Batch: {medicine['batch_number']}) has {qty} units (Min: {threshold})."
        save_alert({
            "alert_id": f"ALT-{uuid.uuid4().hex[:6].upper()}",
            "medicine_id": medicine["medicine_id"],
            "medicine_name": medicine["name"],
            "alert_type": "LOW_STOCK",
            "message": msg,
            "created_at": now_str,
            "status": "ACTIVE",
        })
        send_sns_notification(f"MediStock Low Stock: {medicine['name']}", msg)

    try:
        expiry_date = datetime.strptime(expiry_str, "%Y-%m-%d").date()
        days_left = (expiry_date - datetime.utcnow().date()).days
        if days_left <= 30:
            alert_type = "EXPIRED" if days_left < 0 else "EXPIRING_SOON"
            status_text = "has EXPIRED" if days_left < 0 else f"expires in {days_left} days"
            msg = f"{alert_type.replace('_', ' ')}: {medicine['name']} (Batch: {medicine['batch_number']}) {status_text} ({expiry_str})."
            save_alert({
                "alert_id": f"ALT-{uuid.uuid4().hex[:6].upper()}",
                "medicine_id": medicine["medicine_id"],
                "medicine_name": medicine["name"],
                "alert_type": alert_type,
                "message": msg,
                "created_at": now_str,
                "status": "ACTIVE",
            })
            send_sns_notification(f"MediStock {alert_type}: {medicine['name']}", msg)
    except ValueError:
        pass


def is_expired(medicine):
    try:
        expiry_date = datetime.strptime(medicine["expiry_date"], "%Y-%m-%d").date()
        return expiry_date < datetime.utcnow().date()
    except ValueError:
        return False


def compute_medicine_status(medicine):
    qty = int(medicine["quantity"])
    threshold = int(medicine["min_threshold"])
    try:
        expiry_date = datetime.strptime(medicine["expiry_date"], "%Y-%m-%d").date()
        days_left = (expiry_date - datetime.utcnow().date()).days
    except ValueError:
        days_left = 999

    if days_left < 0:
        return "Expired"
    if qty == 0:
        return "Out of Stock"
    if qty <= threshold:
        return "Low Stock"
    if days_left <= 30:
        return "Expiring Soon"
    return "In Stock"


@app.template_filter("inr")
def format_inr(value):
    """Format a number in Indian Rupee numbering format (e.g. ₹1,25,000)."""
    try:
        num = int(round(float(value or 0)))
    except (ValueError, TypeError):
        return "₹0"
    neg = num < 0
    s = str(abs(num))
    if len(s) <= 3:
        res = s
    else:
        last3 = s[-3:]
        rest = s[:-3]
        parts = []
        while len(rest) > 2:
            parts.append(rest[-2:])
            rest = rest[:-2]
        if rest:
            parts.append(rest)
        res = ",".join(reversed(parts)) + "," + last3
    return f"-₹{res}" if neg else f"₹{res}"


@app.template_filter("med_image")
def med_image_uri(medicine_name, category=""):
    """Map individual medicine names and brands to their own local product image."""
    name = (medicine_name or "").lower()
    cat = (category or "").lower()

    # Individual medicine & brand-specific mapping
    name_map = {
        "paracetamol": "paracetamol.jpg",
        "dolo 650": "dolo_650.jpg",
        "crocin": "crocin.jpg",
        "calpol": "calpol.jpg",
        "azithromycin": "azithromycin.jpg",
        "amoxicillin": "amoxicillin.jpg",
        "cetirizine": "cetirizine.jpg",
        "metformin": "metformin.jpg",
        "omeprazole": "omeprazole.jpg",
        "ibuprofen": "ibuprofen.jpg",
    }

    for key, filename in name_map.items():
        if key in name:
            path = os.path.join(app.root_path, "static", "images", "medicines", filename)
            if os.path.exists(path):
                return f"/static/images/medicines/{filename}"

    # Category fallback if individual image is not yet present
    if "capsule" in cat:
        return "/static/images/medicines/capsules_pack.jpg"
    if "injection" in cat:
        return "/static/images/medicines/injection_vial.jpg"
    if "antibiotic" in cat:
        return "/static/images/medicines/antibiotic_box.jpg"
    if "syrup" in cat or "vitamin" in cat:
        return "/static/images/medicines/capsules_pack.jpg"
    return "/static/images/medicines/tablets_blister.jpg"


@app.context_processor
def inject_globals():
    return {
        "current_role": get_current_role(),
        "categories_list": CATEGORIES,
    }


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    medicines = fetch_all_medicines()
    alerts = fetch_all_alerts()
    transactions = fetch_all_transactions()
    today = datetime.utcnow().date()

    total_medicines = len(medicines)
    total_units = sum(int(m.get("quantity", 0)) for m in medicines)
    low_stock_count = sum(1 for m in medicines if 0 < int(m.get("quantity", 0)) <= int(m.get("min_threshold", 0)))
    out_of_stock_count = sum(1 for m in medicines if int(m.get("quantity", 0)) == 0)
    expiring_soon_count = 0
    suppliers = {m.get("supplier", "").strip() for m in medicines if m.get("supplier", "").strip()}
    total_suppliers = len(suppliers)
    total_inventory_value = sum(
        int(m.get("quantity", 0)) * float(m.get("selling_price", 0) or 0)
        for m in medicines
    )

    category_counts = {}
    category_values = {}
    safe_count = 0
    expiring_90_count = 0
    expired_count = 0
    low_stock_items = []

    for m in medicines:
        m["status"] = compute_medicine_status(m)
        cat = m.get("category", "General")
        qty = int(m.get("quantity", 0))
        min_t = int(m.get("min_threshold", 0))
        p_price = float(m.get("purchase_price", 0) or 0)

        category_counts[cat] = category_counts.get(cat, 0) + qty
        category_values[cat] = round(category_values.get(cat, 0) + (qty * p_price), 2)

        if qty <= min_t:
            low_stock_items.append({"name": m["name"], "qty": qty, "min": min_t})

        try:
            exp = datetime.strptime(m["expiry_date"], "%Y-%m-%d").date()
            days_left = (exp - today).days
            if days_left < 0:
                expired_count += 1
                expiring_soon_count += 1
            elif days_left <= 90:
                expiring_90_count += 1
                if days_left <= 30:
                    expiring_soon_count += 1
            else:
                safe_count += 1
        except ValueError:
            safe_count += 1

    active_alerts = [a for a in alerts if a.get("status") == "ACTIVE"]
    low_stock_alerts = [a for a in active_alerts if a.get("alert_type") == "LOW_STOCK"][:4]
    expiry_alerts = [a for a in active_alerts if a.get("alert_type") in ("EXPIRING_SOON", "EXPIRED")][:4]

    return render_template(
        "index.html",
        medicines=medicines,
        total_medicines=total_medicines,
        total_units=total_units,
        low_stock_count=low_stock_count,
        out_of_stock_count=out_of_stock_count,
        expiring_soon_count=expiring_soon_count,
        total_suppliers=total_suppliers,
        total_inventory_value=round(total_inventory_value, 2),
        category_counts=category_counts,
        category_values=category_values,
        expiry_dist={"safe": safe_count, "expiring": expiring_90_count, "expired": expired_count},
        low_stock_items=low_stock_items[:8],
        active_alerts=active_alerts,
        low_stock_alerts=low_stock_alerts,
        expiry_alerts=expiry_alerts,
        recent_added=[tx for tx in transactions if tx.get("action") == "ADD"][:4],
        recent_issued=[tx for tx in transactions if tx.get("action") == "DISPENSE"][:4],
        recent_updated=[tx for tx in transactions if tx.get("action") == "RESTOCK"][:4],
        recent_transactions=transactions[:5],
    )


@app.route("/inventory")
def inventory():
    search = request.args.get("q", "").strip().lower()
    category = request.args.get("category", "").strip()
    medicines = fetch_all_medicines()

    for m in medicines:
        m["status"] = compute_medicine_status(m)
        m["is_expired"] = is_expired(m)

    if search:
        medicines = [
            m for m in medicines
            if search in m["name"].lower()
            or search in m.get("generic_name", "").lower()
            or search in m["batch_number"].lower()
            or search in m.get("supplier", "").lower()
        ]
    if category:
        medicines = [m for m in medicines if m.get("category") == category]

    return render_template(
        "inventory.html",
        medicines=medicines,
        categories=CATEGORIES,
        search=search,
        selected_category=category,
    )


@app.route("/add", methods=["GET", "POST"])
@role_required("Admin", "Pharmacist")
def add_medicine():
    if request.method == "POST":
        name = request.form.get("name", "").strip()
        if not name:
            flash("Medicine name is required.", "error")
            return redirect(url_for("add_medicine"))

        medicine_id = f"MED-{uuid.uuid4().hex[:6].upper()}"
        quantity = max(0, int(request.form.get("quantity", 0)))
        min_threshold = max(1, int(request.form.get("min_threshold", 10)))

        item = {
            "medicine_id": medicine_id,
            "name": name,
            "generic_name": request.form.get("generic_name", "").strip(),
            "category": request.form.get("category", "Tablets").strip(),
            "manufacturer": request.form.get("manufacturer", "").strip(),
            "batch_number": request.form.get("batch_number", "").strip(),
            "supplier": request.form.get("supplier", "").strip(),
            "purchase_price": float(request.form.get("purchase_price", 0) or 0),
            "selling_price": float(request.form.get("selling_price", 0) or 0),
            "quantity": quantity,
            "min_threshold": min_threshold,
            "mfg_date": request.form.get("mfg_date", "").strip(),
            "expiry_date": request.form.get("expiry_date", "").strip(),
            "storage_location": request.form.get("storage_location", "").strip(),
            "last_updated": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC"),
        }

        save_medicine(item)
        log_transaction(medicine_id, name, "ADD", quantity, f"Added batch {item['batch_number']}")
        check_and_trigger_alerts(item)
        flash(f"Medicine '{name}' added successfully!", "success")
        return redirect(url_for("inventory"))

    return render_template("add_medicine.html", suppliers=SUPPLIERS_DATA)


@app.route("/edit/<medicine_id>", methods=["POST"])
@role_required("Admin", "Pharmacist")
def edit_medicine(medicine_id):
    medicine = fetch_medicine(medicine_id)
    if not medicine:
        flash("Medicine not found.", "error")
        return redirect(url_for("inventory"))

    medicine["name"] = request.form.get("name", medicine["name"]).strip()
    medicine["generic_name"] = request.form.get("generic_name", medicine.get("generic_name", "")).strip()
    medicine["category"] = request.form.get("category", medicine["category"]).strip()
    medicine["manufacturer"] = request.form.get("manufacturer", medicine.get("manufacturer", "")).strip()
    medicine["supplier"] = request.form.get("supplier", medicine.get("supplier", "")).strip()
    medicine["storage_location"] = request.form.get("storage_location", medicine.get("storage_location", "")).strip()
    medicine["min_threshold"] = max(1, int(request.form.get("min_threshold", medicine["min_threshold"])))
    medicine["expiry_date"] = request.form.get("expiry_date", medicine["expiry_date"]).strip()
    medicine["last_updated"] = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")

    save_medicine(medicine)
    check_and_trigger_alerts(medicine)
    flash(f"Updated details for '{medicine['name']}'.", "success")
    return redirect(url_for("inventory"))


@app.route("/update/<medicine_id>", methods=["POST"])
@role_required("Admin", "Pharmacist")
def update_stock(medicine_id):
    medicine = fetch_medicine(medicine_id)
    if not medicine:
        flash("Medicine not found.", "error")
        return redirect(url_for("inventory"))

    action = request.form.get("action", "RESTOCK")
    amount = max(1, int(request.form.get("amount", 0)))
    current_qty = int(medicine["quantity"])

    # Expiry restriction: prevent expired medicines from being distributed
    if action == "DISPENSE" and is_expired(medicine):
        flash(f"BLOCKED: '{medicine['name']}' (Batch {medicine['batch_number']}) is EXPIRED and cannot be distributed!", "error")
        return redirect(url_for("inventory"))

    if action == "DISPENSE":
        if current_qty < amount:
            flash(f"Insufficient stock for '{medicine['name']}'. Available: {current_qty}.", "error")
            return redirect(url_for("inventory"))
        new_qty = current_qty - amount
        qty_change = -amount
    else:
        new_qty = current_qty + amount
        qty_change = amount

    medicine["quantity"] = new_qty
    medicine["last_updated"] = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")

    save_medicine(medicine)
    log_transaction(medicine_id, medicine["name"], action, qty_change, f"Stock updated to {new_qty}")
    check_and_trigger_alerts(medicine)

    flash(f"Updated '{medicine['name']}' stock to {new_qty} units.", "success")
    return redirect(url_for("inventory"))


@app.route("/delete/<medicine_id>", methods=["POST"])
@role_required("Admin")
def delete_medicine(medicine_id):
    medicine = fetch_medicine(medicine_id)
    if medicine:
        delete_medicine_record(medicine_id)
        log_transaction(medicine_id, medicine["name"], "DELETE", 0, "Removed from inventory")
        flash(f"Deleted '{medicine['name']}' from inventory.", "success")
    return redirect(url_for("inventory"))


@app.route("/suppliers")
def suppliers():
    medicines = fetch_all_medicines()
    enriched = []
    for sup in SUPPLIERS_DATA:
        supplied = [m["name"] for m in medicines if m.get("supplier") == sup["name"]]
        enriched.append({**sup, "supplied_medicines": supplied})
    return render_template("suppliers.html", suppliers=enriched)


@app.route("/alerts")
def alerts():
    all_alerts = fetch_all_alerts()
    transactions = fetch_all_transactions()[:25]
    return render_template("alerts.html", alerts=all_alerts, transactions=transactions)


@app.route("/alerts/resolve/<alert_id>", methods=["POST"])
@role_required("Admin", "Pharmacist")
def resolve_alert(alert_id):
    for a in fetch_all_alerts():
        if a["alert_id"] == alert_id:
            a["status"] = "RESOLVED"
            save_alert(a)
            flash(f"Alert {alert_id} marked as resolved.", "success")
            break
    return redirect(url_for("alerts"))


@app.route("/reports")
def reports():
    return render_template("reports.html")


@app.route("/reports/download/<report_type>")
def download_report(report_type):
    output = io.StringIO()
    writer = csv.writer(output)
    medicines = fetch_all_medicines()

    if report_type == "medicines" or report_type == "stock":
        writer.writerow(["ID", "Name", "Generic Name", "Category", "Batch", "Supplier", "Qty", "Min Level", "Expiry Date", "Status"])
        for m in medicines:
            writer.writerow([
                m["medicine_id"], m["name"], m.get("generic_name", ""), m["category"],
                m["batch_number"], m.get("supplier", ""), m["quantity"],
                m["min_threshold"], m["expiry_date"], compute_medicine_status(m)
            ])
    elif report_type == "expiry":
        writer.writerow(["ID", "Name", "Batch", "Expiry Date", "Qty", "Status"])
        for m in sorted(medicines, key=lambda x: x["expiry_date"]):
            writer.writerow([m["medicine_id"], m["name"], m["batch_number"], m["expiry_date"], m["quantity"], compute_medicine_status(m)])
    elif report_type == "suppliers":
        writer.writerow(["Supplier ID", "Name", "Contact", "Email", "Pending Orders", "Last Order"])
        for s in SUPPLIERS_DATA:
            writer.writerow([s["id"], s["name"], s["contact"], s["email"], s["pending_orders"], s["last_order"]])
    else:
        writer.writerow(["Transaction ID", "Medicine", "Action", "Qty Change", "Timestamp", "Notes"])
        for tx in fetch_all_transactions():
            writer.writerow([tx["transaction_id"], tx["medicine_name"], tx["action"], tx["quantity_change"], tx["timestamp"], tx["notes"]])

    return Response(
        output.getvalue(),
        mimetype="text/csv",
        headers={"Content-Disposition": f"attachment;filename=medistock_{report_type}_report.csv"}
    )


@app.route("/health")
def health():
    return jsonify({"status": "healthy", "service": "MediStock", "region": AWS_REGION}), 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)), debug=True)
