# MediStock: Cloud-Based Medical Inventory Management & Automated Stock Monitoring System

## 1. Project Overview
**MediStock** is a cloud-based medical inventory management system built with **Python Flask** and **AWS (DynamoDB, SNS, IAM, EC2)**. It enables hospitals and pharmacies to:
- Manage medicine stock, batch numbers, suppliers, and expiry dates.
- Monitor real-time stock availability and expiring/expired batches.
- Automatically send **low-stock** and **expiry** notifications via **Amazon SNS**.
- Store inventory, alerts, and transaction logs securely in **Amazon DynamoDB**.

---

## 2. Folder Structure
```text
medistock/
├── app.py                  # Flask backend & Boto3 AWS integration
├── requirements.txt        # Python dependencies
├── .env.example            # Sample environment variables
├── README.md               # Complete project documentation
└── templates/              # All HTML, CSS, and JS files (no static/ folder)
    ├── base.html
    ├── index.html
    ├── inventory.html
    ├── add_medicine.html
    └── alerts.html
```

---

## 3. DynamoDB Database Design

MediStock uses **3 Amazon DynamoDB tables**:

| Table Name | Partition Key | Type | Purpose |
| :--- | :--- | :--- | :--- |
| `MediStock_Medicines` | `medicine_id` | String (`S`) | Stores medicine details, batch numbers, quantity, threshold, expiry date, supplier, and price. |
| `MediStock_Alerts` | `alert_id` | String (`S`) | Stores automated low-stock, expiring-soon, and expired alerts. |
| `MediStock_Transactions` | `transaction_id` | String (`S`) | Audit log of all `ADD`, `RESTOCK`, `DISPENSE`, and `DELETE` actions. |

### How to Create the Tables Manually in AWS Console
1. Sign in to the **AWS Management Console** and open **DynamoDB**.
2. Select your target region (e.g., `us-east-1`).
3. Click **Create table** and create each of the 3 tables:
   - **Table 1**:
     - **Table name**: `MediStock_Medicines`
     - **Partition key**: `medicine_id` (`String`)
     - Leave default settings (On-demand or Provisioned) and click **Create table**.
   - **Table 2**:
     - **Table name**: `MediStock_Alerts`
     - **Partition key**: `alert_id` (`String`)
     - Click **Create table**.
   - **Table 3**:
     - **Table name**: `MediStock_Transactions`
     - **Partition key**: `transaction_id` (`String`)
     - Click **Create table**.

---

## 4. Amazon SNS Setup (Low-Stock & Expiry Notifications)
1. Open **Amazon SNS** in the AWS Console.
2. Go to **Topics** → **Create topic**.
3. Choose **Standard**, name it `MediStock-Alerts`, and click **Create topic**.
4. Copy the **Topic ARN** (e.g., `arn:aws:sns:us-east-1:123456789012:MediStock-Alerts`).
5. Click **Create subscription**:
   - **Protocol**: `Email` (or `SMS`)
   - **Endpoint**: Your pharmacy/hospital admin email address.
6. Confirm the subscription from your email inbox.

---

## 5. AWS IAM Setup
Create an IAM Role (for EC2) or IAM User (for local development) with permissions for DynamoDB and SNS:
- Attach `AmazonDynamoDBFullAccess` (or a scoped policy for `MediStock_*` tables).
- Attach `AmazonSNSFullAccess` (or `sns:Publish` on your `MediStock-Alerts` topic ARN).

---

## 6. Running Locally
1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
2. Copy `.env.example` to `.env` and fill in your `AWS_REGION` and `SNS_TOPIC_ARN` (set `DEMO_MODE=true` if you want to test locally without AWS credentials):
   ```bash
   cp .env.example .env
   ```
3. Run the Flask app:
   ```bash
   python app.py
   ```
4. Open `http://127.0.0.1:5000` in your browser.

---

## 7. Deploying on Amazon EC2
1. Launch an **Ubuntu** or **Amazon Linux** EC2 instance with an **IAM Role** attached (DynamoDB + SNS permissions).
2. In the EC2 **Security Group**, allow inbound traffic on **Port 80** (HTTP) or **Port 5000**.
3. SSH into the instance, clone/copy the `medistock/` folder, and install dependencies:
   ```bash
   sudo apt update && sudo apt install -y python3-pip
   pip3 install -r requirements.txt
   ```
4. Set environment variables (`AWS_REGION`, `SNS_TOPIC_ARN`, `FLASK_SECRET_KEY`) and start with Gunicorn:
   ```bash
   gunicorn -w 4 -b 0.0.0.0:5000 app:app
   ```
