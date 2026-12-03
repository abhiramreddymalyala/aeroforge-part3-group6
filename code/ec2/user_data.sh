#!/bin/bash
# AeroForge | EC2 Launch Template user data  (Amazon Linux 2023, t3.micro, instance profile: LabInstanceProfile)
# Each instance in the Auto Scaling group becomes one simulated plant edge gateway that streams
# telemetry into Kinesis Data Streams. EDIT the three variables below before saving the launch template.
OPS_BUCKET="aeroforge-ops-CHANGE-ME"          # bucket that holds code/simulator/edge_gateway_simulator.py
STREAM_NAME="aeroforge-telemetry"
AWS_REGION="us-east-1"

dnf install -y python3-pip stress-ng >/dev/null 2>&1
pip3 install boto3 >/dev/null 2>&1
mkdir -p /opt/aeroforge
aws s3 cp "s3://${OPS_BUCKET}/code/simulator/edge_gateway_simulator.py" /opt/aeroforge/ --region "${AWS_REGION}"

# Pick a plant for this gateway (spread across plants as the group scales out)
PLANTS=(WIC OKC QRO)
PLANT_ID=${PLANTS[$((RANDOM % 3))]}

cat > /etc/systemd/system/aeroforge-gateway.service <<EOF
[Unit]
Description=AeroForge edge gateway simulator (${PLANT_ID})
After=network-online.target
[Service]
Environment=STREAM_NAME=${STREAM_NAME}
Environment=PLANT_ID=${PLANT_ID}
Environment=AWS_REGION=${AWS_REGION}
Environment=INTERVAL_SEC=5
ExecStart=/usr/bin/python3 /opt/aeroforge/edge_gateway_simulator.py
Restart=always
RestartSec=5
[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable --now aeroforge-gateway.service
