-- Task 17: InventoryReleased becomes a history trigger. contracts/events.md
-- says InventoryReleased moves CANCELLED -> CANCELLED as a "history entry
-- only"; the user approved adding it to the trigger list in contracts/http.md.

-- +goose Up
ALTER TABLE order_history DROP CONSTRAINT order_history_trigger_check;
ALTER TABLE order_history ADD CONSTRAINT order_history_trigger_check CHECK ("trigger" IN (
    'OrderCreated', 'InventoryReserved', 'InventoryRejected',
    'PaymentInitiated', 'PaymentConfirmed', 'PaymentFailed',
    'PaymentTimedOut', 'CancelRequested', 'ExpiryElapsed', 'InventoryReleased'));

-- +goose Down
ALTER TABLE order_history DROP CONSTRAINT order_history_trigger_check;
ALTER TABLE order_history ADD CONSTRAINT order_history_trigger_check CHECK ("trigger" IN (
    'OrderCreated', 'InventoryReserved', 'InventoryRejected',
    'PaymentInitiated', 'PaymentConfirmed', 'PaymentFailed',
    'PaymentTimedOut', 'CancelRequested', 'ExpiryElapsed'));
