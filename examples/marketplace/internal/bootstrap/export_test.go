package bootstrap

// Role is a role to provision, for a test of roles of its own: the platform's are every test's.
type Role = role

// NewRole makes a Role.
func NewRole(name, password string, bypassRLS bool) Role { return role{name, password, bypassRLS} }

// Provision is provision.
var Provision = provision

// RolesLock is the advisory lock a provisioner creates roles under.
const RolesLock = rolesLock
