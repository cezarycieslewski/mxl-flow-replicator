# Attach an EFA to an existing stopped EC2 instance (AWS console)

Dec 11, 2026

## Before you start

An existing instance keeps its primary network interface: it can't be detached or turned into an EFA. You add the EFA as a **second interface**, and only while the instance is **stopped**. Do the steps below on every server that will send or receive MXL flows.

- **Instance type:** it must support EFA, and for MXL Fabrics it must have **RDMA write** (for example `g6.8xlarge`, `g6e.8xlarge`, `g7.8xlarge`). Instance types with only one network card take one EFA.
- **Same Availability Zone:** the EFA must be created in a subnet in the instance's AZ. It can't move to another subnet later. All MXL servers that exchange flows must be in one AZ, ideally in one cluster placement group.
- **Interface type:** use **EFA-only** for this purpose. It carries only EFA traffic, gets no IP address and changes nothing in the OS routing. **EFA with ENA** also adds a second IP address in the subnet, which can cause asymmetric routing and needs OS configuration.
- **Public IP:** an instance with a second network interface does not get a new auto-assigned public IPv4 address when it starts. If you reach the server through its public IP, give the primary interface an **Elastic IP** first, or use Session Manager or a private address.
- **Downtime and data:** the instance is stopped during the change. Data on instance-store volumes is lost on stop; EBS volumes are kept.

## Step 1: Create the EFA security group

EFA traffic flows only between interfaces that share a security group allowing all traffic to and from itself. Create it once and use it on the EFA of every MXL server.

1. Open the EC2 console and choose **Security Groups** > **Create security group**.
2. Name it, for example `mxl-efa`, choose the instance's **VPC**, and choose **Create security group**.
3. On the **Details** tab, copy the **Security group ID** (`sg-…`).
4. Choose **Actions** > **Edit inbound rules** > **Add rule**: Type **All traffic**, Source **Custom**, the security group's own ID. Choose **Save rules**.
5. Choose **Actions** > **Edit outbound rules** > **Add rule**: Type **All traffic**, Destination **Custom**, the security group's own ID. Choose **Save rules**.

The self-referencing inbound and outbound rules are mandatory: without them EFA traffic between the servers is blocked. An outbound rule to \`0.0.0.0/0\` alone is not enough: EFA traffic is not IP, so only a rule that names the security group itself matches it. In testing, EFA sent nothing (\`tx\_pkts\` stayed 0) until the outbound rule to the group's own ID was added. SSH and the Agent API port (8080) stay on the instance's existing security group on the primary interface.

## Step 2: Note the subnet and stop the instance

1. Choose **Instances** and select the instance.
2. On the **Networking** tab, note the **Availability Zone** and **Subnet ID**. The EFA goes into this subnet, or another subnet in the same AZ.
3. If you connect through an auto-assigned public IP, allocate an **Elastic IP** and associate it with the instance now (**Elastic IPs** > **Allocate Elastic IP address** > **Actions** > **Associate Elastic IP address**).
4. Choose **Instance state** > **Stop instance** > **Stop**.
5. Wait until **Instance state** shows **Stopped**. The attach step is refused while the instance is running or stopping.

## Step 3: Create the EFA network interface

1. In the navigation pane, choose **Network Interfaces** > **Create network interface**.
2. **Description:** for example `mxl-efa-<server name>`.
3. **Subnet:** the subnet you noted in Step 2.
4. **Interface type:** **EFA-only**. (Choose **EFA with ENA** only if you also want a second IP address on this interface; then set **Private IPv4 address** to **Auto-assign**.)
5. **Security groups:** select only `mxl-efa` from Step 1.
6. Choose **Create network interface** and note its ID (`eni-…`).

An EFA-only interface has no IP address and can't take an Elastic IP; that is expected.

## Step 4: Attach the EFA and start the instance

1. In **Network Interfaces**, select the new EFA.
2. Choose **Actions** > **Attach**.
3. Choose the stopped instance. If the console asks for a **network card**, keep **0** on single-card instances such as `g6.8xlarge`; on multi-card instances pick the card that should carry EFA.
4. Choose **Attach**.
5. Go to **Instances**, select the instance, open the **Networking** tab and check that it now lists two network interfaces, the second with interface type **EFA-only** (or **EFA**).
6. Choose **Instance state** > **Start instance**.

The same attach is available from **Instances** > **Actions** > **Networking** > **Attach network interface**. To detach later, stop the instance again: an EFA can't be attached or detached while the instance runs.

## Step 5: Install the EFA software and verify

The console step only adds the device; the OS needs the EFA kernel driver and libfabric. Connect to the instance (SSH or Session Manager) and run:

```bash
# Ubuntu / Debian (Amazon Linux, RHEL, Rocky: sudo yum update -y)
sudo apt-get update && sudo apt-get upgrade -y
sudo reboot

# after reconnecting
curl -O https://efa-installer.amazonaws.com/aws-efa-installer-latest.tar.gz
tar -xf aws-efa-installer-latest.tar.gz && cd aws-efa-installer
sudo ./efa_installer.sh -y
```

Reboot only if the installer asks; otherwise log out and back in. Then check:

```bash
ls /dev/infiniband/                       # expect uverbs0
/opt/amazon/efa/bin/fi_info -p efa -t FI_EP_RDM
```

`fi_info` should print `provider: efa`, `type: FI_EP_RDM` and `protocol: FI_PROTO_EFA`. If it prints nothing, the EFA is not attached or the driver did not load.

The installer also adds Open MPI by default; MXL does not need it, but it is harmless. Delete the tarball and the extracted folder afterwards if you will build an AMI from this instance.

## Step 6: Run the MXL replicator agent on EFA

The agent has been run over EFA between two `g6.8xlarge` instances. On AWS always use the `efa` provider; `tcp` is only for test set-ups without RDMA. Run the agent with the EFA device mapped and locked memory unlimited. Leave `FABRICS_NODE` and the interface allow-list empty: an EFA address is not an IP address, and with one EFA per instance the agent picks it on its own.

```bash
docker run -d --name mxl-replicator-agent --network host --ipc host \
  --device /dev/infiniband:/dev/infiniband \
  --cap-add IPC_LOCK --ulimit memlock=-1 \
  -v /dev/shm:/dev/shm \
  -e MXL_DOMAINS=/dev/shm/mxl -e FABRICS_PROVIDER=efa \
  ghcr.io/cezarycieslewski/mxl-flow-replicator:latest
```

Mounting all of `/dev/shm` lets the agent serve every MXL domain on the instance (`/dev/shm/mxl`, `/dev/shm/mxl2`, …): it finds them on its own.

Then check, in this order:

1. `docker exec mxl-replicator-agent fi_info -p efa` lists the EFA. If it does not, the libfabric inside the image was built without EFA support; as a workaround add `-v /opt/amazon/efa:/opt/amazon/efa:ro -e LD_LIBRARY_PATH=/opt/mxl/lib:/opt/amazon/efa/lib` to use the host's libfabric (untested).
2. `curl -s localhost:8080/agent/v1/interfaces?provider=efa` returns an interface with `"remoteWrite": true`. `false` means the instance type has no RDMA write and MXL Fabrics cannot use it.
3. Run the Postman collection with the `aws-efa` environment from the repository (`provider` = `efa`, with your agents' URLs). The EFA provider ignores the target `service` port.

Repeat Steps 2–6 on the second server, using the same `mxl-efa` security group.

## Troubleshooting

| Symptom | Likely cause | Fix |
| --- | --- | --- |
| **Attach** is refused | Instance is running or stopping | Wait for **Stopped** (Step 2) |
| Instance not offered in the attach dialog | EFA is in another Availability Zone | Recreate the EFA in a subnet in the instance's AZ |
| Error that the instance type does not support EFA | Instance type has no EFA | Change the instance type while stopped, or use another instance |
| Server unreachable after start | Auto-assigned public IP was not given again | Associate an Elastic IP with the primary interface |
| `fi_info -p efa` prints nothing | Installer not run, reboot pending, or EFA not attached | Check the **Networking** tab, rerun Step 5 |
| Agent: `interface-not-found` for `efa` | Image libfabric lacks EFA, or `/dev/infiniband` not mapped | Step 6, check 1 |
| Target created, initiator attached, no grains on B | Security group lacks the self-referencing rules (outbound to \`0.0.0.0/0\` does not count), or servers in different AZs | Step 1 on both EFAs; same AZ |
| `remoteWrite: false` | Instance type has EFA but no RDMA write | Use a type with RDMA write |

Limits to keep in mind: EFA traffic does not cross Availability Zones or VPCs and is not routable; instance types with one network card take one EFA.

## Sources

- [Create and attach an EFA](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/create-efa.html)
- [Get started with EFA: security group and installer](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/efa-start.html)
- [Attach a network interface](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/network-interface-attachments.html)
- [EFA supported instance types and limitations](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/efa.html)
- [Multiple network cards and EFA-only interfaces](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/efa-acc-inst-types.html)
