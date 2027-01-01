package com.auditflow.gateway.security;

import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/** One home-customer role per identity. Platform access is an independent grant. */
public final class Roles {

    public static final String USER = "USER";
    public static final String OPERATOR = "OPERATOR";
    public static final String OPERATORS_GROUP = "operators";
    public static final String DEV_ROLES_HEADER = "X-Roles";

    public enum Permission { PREVIEW_RULES, EXPORT_REPORTS, MANAGE_RULES }

    enum CustomerRole {
        AUDITOR("customer-auditors"),
        ANALYST("customer-analysts", Permission.PREVIEW_RULES, Permission.EXPORT_REPORTS),
        ADMIN("customer-admins", Permission.PREVIEW_RULES, Permission.EXPORT_REPORTS, Permission.MANAGE_RULES);

        private final String group;
        private final Set<Permission> permissions;

        CustomerRole(String group, Permission... permissions) {
            this.group = group;
            this.permissions = Set.of(permissions);
        }

        /** Ignore unrelated groups. Missing or conflicting assignments never elevate access. */
        private static CustomerRole resolve(Collection<?> claims, Function<CustomerRole, String> key) {
            CustomerRole match = null;
            for (CustomerRole role : values()) {
                int count = Collections.frequency(claims, key.apply(role));
                if (count > 0) {
                    if (match != null || count != 1) {
                        return null;
                    }
                    match = role;
                }
            }
            return match;
        }
    }

    private Roles() {
    }

    static List<GrantedAuthority> fromGroups(List<?> groups) {
        return authorities(CustomerRole.resolve(groups, role -> role.group), groups.contains(OPERATORS_GROUP));
    }

    static List<GrantedAuthority> fromDevRoles(Set<String> names) {
        // Only the isolated fixture profile accepts simulated identities.
        CustomerRole role = CustomerRole.resolve(names, CustomerRole::name);
        return authorities(role == null ? CustomerRole.AUDITOR : role, names.contains(OPERATOR));
    }

    private static List<GrantedAuthority> authorities(CustomerRole role, boolean operator) {
        List<GrantedAuthority> authorities = new ArrayList<>();
        authorities.add(new SimpleGrantedAuthority("ROLE_" + USER));
        if (role != null) {
            authorities.add(new SimpleGrantedAuthority("ROLE_" + role.name()));
        }
        if (operator) {
            authorities.add(new SimpleGrantedAuthority("ROLE_" + OPERATOR));
        }
        return List.copyOf(authorities);
    }

    /** Keep the API order stable and omit Spring's authentication metadata. */
    public static Set<String> names(Collection<? extends GrantedAuthority> authorities) {
        Set<String> granted = authorities.stream().map(GrantedAuthority::getAuthority).collect(Collectors.toSet());
        Set<String> names = new LinkedHashSet<>();
        if (granted.contains("ROLE_" + USER)) {
            names.add(USER);
        }
        Arrays.stream(CustomerRole.values()).map(CustomerRole::name)
                .filter(name -> granted.contains("ROLE_" + name)).forEach(names::add);
        if (granted.contains("ROLE_" + OPERATOR)) {
            names.add(OPERATOR);
        }
        return names;
    }

    static Set<Permission> permissions(Set<String> roles) {
        CustomerRole role = CustomerRole.resolve(roles, CustomerRole::name);
        return role == null ? Set.of() : role.permissions;
    }

    static String customerRole(Set<String> roles) {
        CustomerRole role = CustomerRole.resolve(roles, CustomerRole::name);
        return role == null ? null : role.name();
    }
}
