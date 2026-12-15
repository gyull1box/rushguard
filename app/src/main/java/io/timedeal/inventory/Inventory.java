package io.timedeal.inventory;

import jakarta.persistence.*;

@Entity
@Table(name = "inventory")
class Inventory {
    @Id long dealId;
    int initialQty;
    int availableQty;
    @Version long version;
}
