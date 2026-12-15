# vtds-cluster-kvm

A KVM-based vTDS Cluster Layer Implementation.

## Description

This Cluster Layer Implementation provides the code and
[base configuration](https://github.com/Cray-HPE/vtds-cluster-kvm/blob/main/vtds_cluster_kvm/private/config/config.yaml)
to deploy KVM Virtual Nodes on Ubuntu-based Virtual Blades for use under
vTDS. For more information about configuring this Layer Implementation
see the annotated base configuration linked above.

A brief introduction to vTDS can be found in the [vTDS Core Project
Repository](https://github.com/Cray-HPE/vtds-core/blob/main/README.md).

## What the Cluster Layer Does

The Cluster Layer turns the Virtual Blades prepared by the lower layers
into a cluster of Virtual Nodes connected by Virtual Networks.

### Layer Dependencies

This Layer Implementation relies on the layers beneath it:

- The Provider Layer supplies the Virtual Blades, their Blade
  Interconnect addresses and SSH access to them. This layer uses that
  access to copy its configuration and deployment scripts to each
  Virtual Blade and run them there.
- The Platform Layer supplies the virtualization software on the
  Virtual Blades (libvirt, QEMU / KVM and related packages) and the
  Python environment used to run the deployment script. For example,
  [vtds-platform-ubuntu](https://github.com/Cray-HPE/vtds-platform-ubuntu/blob/main/README.md)
  provides these on Ubuntu Virtual Blades.

### Virtual Nodes

Virtual Nodes are described by node classes in the `cluster.node_classes`
section of the configuration. The base configuration provides these
node classes as `pure_base_class` templates, which are not deployed
themselves:

| Node class | Description |
|---|---|
| `ubuntu_24_04_node` | The root template. Debian-family node created from a qcow2 cloud image and customized with `virt-customize`. |
| `ubuntu_net_boot` | A node that boots from the network using UEFI (OVMF) instead of from a disk image. |
| `rocky_linux_node` | RedHat-family node installed from an ISO image using `kickstart`. |
| `rocky_net_boot` | A RedHat-family node that boots from the network. |

To deploy nodes, define a class in an overlay that derives from one of
these using `parent_class`, sets `node_count` to a non-zero value, and
sets `host_blade.blade_class` to the class of Virtual Blade that will
host the nodes. `host_blade.instance_capacity` sets how many nodes of
the class each Virtual Blade can host. The class also controls CPU
count, memory size, boot disk, additional disks and partitions, node
and host naming, and network interfaces. Node classes may be changed
or removed using the `delete` setting on the pieces that support it
(disks, partitions and interfaces).

### Virtual Networks

- **Host Blade Network:** every Virtual Node is connected to a
  blade-local network that is shared only by the Virtual Nodes on a
  given Virtual Blade and that Virtual Blade. The same addresses
  (default `10.234.0.0/16`) are reused on every blade, and traffic on
  this network does not leave the blade. It gives vTDS a reliable way
  to reach Virtual Nodes regardless of how the rest of the cluster is
  configured.
- **Cluster Networks:** the `cluster.networks` section describes
  networks that span Virtual Blades. These are built on a Blade
  Interconnect using VxLAN tunnels (identified by `tunnel_id`) in a
  static mesh between the blades connected to the network, with a
  Linux bridge on each blade. Addressing, gateway, name servers and
  DHCP are configured per network. DHCP is served by Kea DHCP4 on
  the Virtual Blade named as the DHCP server for the network. The
  base configuration includes an example network that is marked
  `delete: true` so it is not built unless you override that setting.

### What Happens When You Deploy and Remove

- `vtds validate` checks the configuration, including the installer
  configuration of each node class.
- `vtds deploy` copies the cluster configuration and deployment scripts
  to every Virtual Blade and runs the deployment script there. The
  script builds the networks and the Virtual Nodes' disks, defines the
  nodes in libvirt and starts them if the class is configured to start
  on creation. Virtual Nodes of net-boot classes are not started on
  creation.
- `vtds remove` does not remove anything at this layer. The Virtual
  Nodes live on the Virtual Blades, which are released when the Provider
  Layer is removed.

### SSH Access

Virtual Nodes use the same SSH key as the Virtual Blades that host
them. Other layers reach Virtual Nodes through the Cluster API, which
tunnels SSH through the hosting Virtual Blade.

## Using the Cluster Layer Implementation

To use this Cluster Layer Implementation, set the Cluster Layer in your
core configuration to pull in `vtds-cluster-kvm`. Here is the form of
the configuration for pulling it from PyPI:

```
    cluster:
      package: vtds-cluster-kvm
      module: vtds_cluster_kvm
      source_type: pypi
      metadata:
        version: null
```

and from GitHub:

```
    cluster:
      package: vtds-cluster-kvm
      module: vtds_cluster_kvm
      source_type: git
      metadata:
        url: "git@github.com:Cray-HPE/vtds-cluster-kvm.git"
        version: null
```

A `null` version selects the latest release (PyPI) or the `main` branch
(GitHub). The canned core configurations in
[vtds-configs](https://github.com/Cray-HPE/vtds-configs) already include
this Layer Implementation along with node class and network overlays
for specific applications, so you usually only need to override
settings in them. Instructions for building a vTDS can be found in the
[vTDS Core Getting Started guide](https://github.com/Cray-HPE/vtds-core/blob/main/README.md#getting-started-with-vtds).
