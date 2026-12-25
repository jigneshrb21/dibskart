package com.dibskart.common.error;

import org.hibernate.exception.ConstraintViolationException;
import org.postgresql.util.PSQLException;

public final class ConstraintViolations {

    private ConstraintViolations() {
    }

    public static boolean hasConstraint(Throwable ex, String expectedConstraintName) {
        Throwable current = ex;
        while (current != null) {
            if (current instanceof PSQLException psqlEx && psqlEx.getServerErrorMessage() != null) {
                String constraint = psqlEx.getServerErrorMessage().getConstraint();
                if (expectedConstraintName.equalsIgnoreCase(constraint)) {
                    return true;
                }
            }
            if (current instanceof ConstraintViolationException hibernateEx) {
                String constraint = hibernateEx.getConstraintName();
                if (expectedConstraintName.equalsIgnoreCase(constraint)) {
                    return true;
                }
            }
            current = current.getCause();
        }
        return false;
    }
}
