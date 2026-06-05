const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
const wsUrl = `${protocol}//${window.location.host}/ws`;
const ws = new WebSocket(wsUrl);
const transactionFeed = document.getElementById('transaction-feed');
const totalTransactionsEl = document.getElementById('total-transactions');
const totalFraudEl = document.getElementById('total-fraud');
const fraudRateEl = document.getElementById('fraud-rate');
const connectionStatus = document.getElementById('connection-status');

let stats = {
    total_transactions: 0,
    total_fraud: 0
};

ws.onopen = () => {
    connectionStatus.textContent = 'Connected';
    connectionStatus.className = 'status-connected';
};

ws.onclose = () => {
    connectionStatus.textContent = 'Disconnected';
    connectionStatus.className = 'status-disconnected';
};

ws.onmessage = (event) => {
    const data = JSON.parse(event.data);
    
    if (data.type === 'init') {
        stats = data.stats;
        updateStats();
        data.stats.recent_transactions.forEach(addTransactionToTable);
    } else {
        stats.total_transactions++;
        if (data.is_fraud) {
            stats.total_fraud++;
        }
        updateStats();
        addTransactionToTable(data);
    }
};

function updateStats() {
    totalTransactionsEl.textContent = stats.total_transactions;
    totalFraudEl.textContent = stats.total_fraud;
    
    const rate = stats.total_transactions > 0 
        ? ((stats.total_fraud / stats.total_transactions) * 100).toFixed(2) 
        : 0;
    fraudRateEl.textContent = `${rate}%`;
}

function addTransactionToTable(transaction) {
    const row = document.createElement('tr');
    if (transaction.is_fraud) {
        row.className = 'fraud-row';
    }
    
    const timestamp = new Date().toLocaleTimeString();
    
    row.innerHTML = `
        <td>${timestamp}</td>
        <td>${transaction.id || 'N/A'}</td>
        <td>$${transaction.amount.toFixed(2)}</td>
        <td>${transaction.user_id || 'N/A'}</td>
        <td>
            <span class="status-badge ${transaction.is_fraud ? 'status-fraud' : 'status-ok'}">
                ${transaction.is_fraud ? 'FRAUD' : 'OK'}
            </span>
        </td>
    `;
    
    transactionFeed.prepend(row);
    
    // Limit rows to 50
    if (transactionFeed.children.length > 50) {
        transactionFeed.removeChild(transactionFeed.lastChild);
    }
}
