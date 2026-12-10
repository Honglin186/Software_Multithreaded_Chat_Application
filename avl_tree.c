#include <arpa/inet.h>
#include <stddef.h>
#include <stdint.h>



int compare_address(const struct sockaddr_in *a, const struct sockaddr_in *b){
    uint32_t ip_a = a->sin_addr.s_addr;
    uint32_t ip_b = b->sin_addr.s_addr;

    if(ip_a < ip_b){
        return -1;
    }
    if(ip_a > ip_b){
        return 1;
    }

    uint16_t port_a = a->sin_port;
    uint16_t port_b = b->sin_port;

    if(port_a < port_b){
        return -1;
    }
    if(port_a > port_b){
        return 1;
    }
    return 0;
}

int client_height(Client *c){
    if(c == NULL){
        return 0;
    }
    return c->height;
}

void update_height(Client *c){
    int left_height = client_height(c->left);
    int right_height = client_height(c->right);

    if(left_height > right_height){
        c->height = left_height + 1;
    }
    else{
        c->height = right_height + 1;
    }
}

int balance_factor(Client *c){
    return client_height(c->left) - client_height(c->right);
}

void rotate_left(Client **root){
    Client *old_root = *root;
    Client *new_root = old_root->right;

    old_root->right = new_root->left;
    new_root->left = old_root;

    update_height(old_root);
    update_height(new_root);
    *root = new_root;
}

void rotate_right(Client **root){
    Client *old_root = *root;
    Client *new_root = old_root->left;

    old_root->left = new_root->right;
    new_root->right = old_root;

    update_height(old_root);
    update_height(new_root);
    *root = new_root;
}

void balance_client_tree(Client **root){
    Client *c = *root;
    if(c == NULL){
        return;
    }

    update_height(c);
    int balance = balance_factor(c);

    if(balance > 1){
        if(balance_factor(c->left) < 0){
            rotate_left(&c->left);
        }
        rotate_right(root);
    }
    else if(balance < -1){
        if(balance_factor(c->right) > 0){
            rotate_right(&c->right);
        }
        rotate_left(root);
    }
}

void insert_client_node(Client **root, Client *target){
    Client *c = *root;
    if(c == NULL){
        target->left = NULL;
        target->right = NULL;
        target->height = 1;
        *root = target;
        return;
    }

    int order = compare_address(&target->address, &c->address);
    if(order < 0){
        insert_client_node(&c->left, target);
    }
    else if(order > 0){
        insert_client_node(&c->right, target);
    }
    else{
        return;
    }

    balance_client_tree(root);
}

Client *separate_min_client(Client **root){
    Client *c = *root;
    if(c->left == NULL){
        *root = c->right;
        c->right = NULL;
        return c;
    }

    Client *smallest = separate_min_client(&c->left);
    balance_client_tree(root);
    return smallest;
}

void separate_client_node(Client **root, Client *target){
    Client *c = *root;
    if(c == NULL || target == NULL){
        return;
    }

    int order = compare_address(&target->address, &c->address);
    if(order < 0){
        separate_client_node(&c->left, target);
    }
    else if(order > 0){
        separate_client_node(&c->right, target);
    }
    else{
        if(c != target){
            return;
        }

        if(c->left == NULL){
            *root = c->right;
        }
        else if(c->right == NULL){
            *root = c->left;
        }
        else{
            Client *replacement = separate_min_client(&c->right);
            replacement->left = c->left;
            replacement->right = c->right;
            *root = replacement;
        }

        c->left = NULL;
        c->right = NULL;
        c->height = 1;
    }

    balance_client_tree(root);
}