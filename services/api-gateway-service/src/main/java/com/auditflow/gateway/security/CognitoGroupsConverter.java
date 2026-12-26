package com.auditflow.gateway.security;

import org.springframework.core.convert.converter.Converter;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.oauth2.jwt.Jwt;

import java.util.Collection;
import java.util.List;

/** Accept only exact group names from a verified ID token with a well-formed group list. */
public class CognitoGroupsConverter implements Converter<Jwt, Collection<GrantedAuthority>> {

    static final String GROUPS_CLAIM = "cognito:groups";

    @Override
    public Collection<GrantedAuthority> convert(Jwt jwt) {
        Object claim = jwt.getClaims().get(GROUPS_CLAIM);
        if (claim instanceof List<?> groups && groups.stream().allMatch(String.class::isInstance)) {
            return Roles.fromGroups(groups);
        }
        return Roles.fromGroups(List.of());
    }
}
