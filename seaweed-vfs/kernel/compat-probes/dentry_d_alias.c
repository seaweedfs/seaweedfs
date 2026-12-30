// SPDX-License-Identifier: GPL-2.0
/*
 * Compat feature probe — compiles only if d_alias is a member of struct dentry
 * itself (older kernels have it in the union d_u). The top-level Makefile turns
 * a successful build of this TU into -DHAVE_DENTRY_D_ALIAS.
 */
#include <linux/dcache.h>
#include <linux/module.h>

struct hlist_node *swvfs_probe_d_alias(struct dentry *d)
{
	return &d->d_alias;
}

MODULE_LICENSE("GPL");
