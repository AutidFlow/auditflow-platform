package com.auditflow.gateway.data;

import org.springframework.stereotype.Repository;

import java.util.Optional;

/** The {@code customers} table: display names for tenant ids. */
@Repository
public class CustomerRepository {

    private final TenantJdbc tenant;

    public CustomerRepository(TenantJdbc tenant) {
        this.tenant = tenant;
    }

    public Optional<String> findName(String customerId) {
        return tenant.read(customerId, jdbc -> jdbc.query("SELECT name FROM customers WHERE customer_id = ?",
                (rs, i) -> rs.getString("name"), customerId)).stream().findFirst();
    }
}
