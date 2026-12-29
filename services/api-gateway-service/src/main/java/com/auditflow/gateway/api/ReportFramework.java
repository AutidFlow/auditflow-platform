package com.auditflow.gateway.api;

import com.auditflow.common.controls.ControlCatalogue.Framework;

import java.util.List;

/**
 * A framework there is a report for.
 *
 * @param source the document its controls come from
 */
public record ReportFramework(String id, String title, String source, List<Control> controls) {

    public record Control(String id, String title) {
    }

    public static ReportFramework of(Framework framework) {
        return new ReportFramework(framework.id(), framework.title(), framework.source(),
                framework.controls().stream().map(control -> new Control(control.id(), control.title())).toList());
    }
}
