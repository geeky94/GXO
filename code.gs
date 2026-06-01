const PROJECT_ID = 'xpo-data-cloud';
const DATASET_ID = 'xpotools';
const ASSET_TRANSACTION_TABLE = 'asset_transaction_log';
const ASSET_MASTER_TABLE = 'asset_consoliated_list';
const EMPLOYEE_TABLE = 'asset_manage_emp_list';
const BIGQUERY_LOCATION = 'US';

// Add valid manager employee IDs here. These are compared as trimmed strings.
const MANAGER_OVERRIDE_IDS = [
  // '12345',
  // '67890',
];

function normalizeId_(value) {
  return String(value || '').trim();
}

function isValidManagerOverrideId_(managerId) {
  const normalizedManagerId = normalizeId_(managerId);
  if (!normalizedManagerId) return false;

  return MANAGER_OVERRIDE_IDS
    .map(function(id) { return normalizeId_(id); })
    .filter(Boolean)
    .indexOf(normalizedManagerId) !== -1;
}

function runBigQuery_(request) {
  const queryRequest = Object.assign({
    useLegacySql: false,
    location: BIGQUERY_LOCATION
  }, request);

  const queryResults = BigQuery.Jobs.query(queryRequest, PROJECT_ID);
  if (queryResults.jobComplete) {
    return queryResults;
  }

  const jobId = queryResults.jobReference.jobId;
  let results;
  let attempts = 0;

  do {
    Utilities.sleep(500);
    results = BigQuery.Jobs.getQueryResults(PROJECT_ID, jobId, {
      location: BIGQUERY_LOCATION,
      timeoutMs: 10000
    });
    attempts++;
  } while (!results.jobComplete && attempts < 20);

  if (!results.jobComplete) {
    throw new Error('BigQuery job did not complete in time.');
  }

  return results;
}

function stringParam_(name, value) {
  return {
    name: name,
    parameterType: { type: 'STRING' },
    parameterValue: { value: String(value || '') }
  };
}

function stringArrayParam_(name, values) {
  return {
    name: name,
    parameterType: {
      type: 'ARRAY',
      arrayType: { type: 'STRING' }
    },
    parameterValue: {
      arrayValues: values.map(function(value) {
        return { value: String(value || '') };
      })
    }
  };
}

function getSelectedOption() {
  return PropertiesService.getUserProperties().getProperty('selectedWarehouse')
    || PropertiesService.getScriptProperties().getProperty('selectedWarehouse')
    || '';
}

function getBadgeSuggestions(query) {
  const safeQuery = normalizeId_(query).toLowerCase();
  if (!safeQuery) return [];

  const sql = `
    SELECT badge, full_name
    FROM \`${PROJECT_ID}.${DATASET_ID}.${EMPLOYEE_TABLE}\`
    WHERE LOWER(badge) LIKE @badgePrefix
    ORDER BY badge
    LIMIT 25
  `;

  try {
    const results = runBigQuery_({
      query: sql,
      parameterMode: 'NAMED',
      queryParameters: [
        stringParam_('badgePrefix', safeQuery + '%')
      ]
    });

    const rows = results.rows || [];
    return rows.map(function(row) {
      return {
        badgeId: (row.f[0] || {}).v || '',
        employeeName: (row.f[1] || {}).v || '',
        employeeDepartment: null
      };
    });
  } catch (error) {
    Logger.log('ERROR in getBadgeSuggestions: ' + error.message);
    return [];
  }
}

function getEmployeeById(id) {
  const employeeId = normalizeId_(id);
  if (!employeeId) return null;

  const results = queryAssetManageEmpBigQuery(employeeId, '');
  const match = results.find(function(employee) {
    return String(employee['EMP ID']) === employeeId;
  });

  if (!match) return null;

  return {
    employeeName: match['EMP FULL NAME'],
    employeeDepartment: match['DEPARTMENT']
  };
}

function queryAssetManageEmpBigQuery(idQuery, nameQuery) {
  const safeId = normalizeId_(idQuery);
  const safeName = normalizeId_(nameQuery).toLowerCase();

  const sql = `
    SELECT
      employee_id,
      full_name,
      department,
      FORMAT_TIMESTAMP("%Y-%m-%d %H:%M:%S", last_transaction_at),
      last_asset_serial,
      action
    FROM \`${PROJECT_ID}.${DATASET_ID}.${EMPLOYEE_TABLE}\`
    WHERE
      (@idParam = '' OR badge LIKE @idSearch OR employee_id LIKE @idSearch)
      AND (@nameParam = '' OR LOWER(full_name) LIKE @nameSearch)
    ORDER BY last_transaction_at DESC
    LIMIT 100
  `;

  const results = runBigQuery_({
    query: sql,
    parameterMode: 'NAMED',
    queryParameters: [
      stringParam_('idParam', safeId),
      stringParam_('idSearch', '%' + safeId + '%'),
      stringParam_('nameParam', safeName),
      stringParam_('nameSearch', '%' + safeName + '%')
    ]
  });

  const rows = results.rows || [];
  return rows.map(function(row) {
    return {
      'EMP ID': (row.f[0] || {}).v || '',
      'EMP FULL NAME': (row.f[1] || {}).v || '',
      'DEPARTMENT': (row.f[2] || {}).v || '',
      'LAST ACTIVITY TIME': (row.f[3] || {}).v || '',
      'LAST SCANNED ASSET': (row.f[4] || {}).v || '',
      'ACTION': (row.f[5] || {}).v || ''
    };
  });
}

/**
 * Returns assets currently held by a user.
 *
 * A user is considered to hold a serial only when that user's latest
 * non-deleted transaction for the serial is Check Out. A later Check In removes
 * the serial from the active holdings list.
 */
function getUserCurrentHoldings(badgeId) {
  const safeBadgeId = normalizeId_(badgeId);
  if (!safeBadgeId) return [];

  const sql = `
    WITH ranked_transactions AS (
      SELECT
        Serial_Number,
        Type,
        Status,
        Last_Transaction,
        ROW_NUMBER() OVER (
          PARTITION BY Serial_Number
          ORDER BY Last_Transaction DESC
        ) AS row_num
      FROM \`${PROJECT_ID}.${DATASET_ID}.${ASSET_TRANSACTION_TABLE}\`
      WHERE User = @badgeId
        AND IFNULL(is_deleted, FALSE) = FALSE
    )
    SELECT Serial_Number, Type
    FROM ranked_transactions
    WHERE row_num = 1
      AND Status = 'Check Out'
  `;

  const results = runBigQuery_({
    query: sql,
    parameterMode: 'NAMED',
    queryParameters: [
      stringParam_('badgeId', safeBadgeId)
    ]
  });

  const rows = results.rows || [];
  return rows.map(function(row) {
    return {
      serial: (row.f[0] || {}).v || '',
      type: (row.f[1] || {}).v || ''
    };
  });
}

function getAssetTypesBySerial_(serials) {
  const normalizedSerials = serials
    .map(function(serial) { return normalizeId_(serial); })
    .filter(Boolean);

  if (normalizedSerials.length === 0) return {};

  const sql = `
    SELECT SerialNumber, AssetType
    FROM \`${PROJECT_ID}.${DATASET_ID}.${ASSET_MASTER_TABLE}\`
    WHERE SerialNumber IN UNNEST(@serials)
  `;

  const results = runBigQuery_({
    query: sql,
    parameterMode: 'NAMED',
    queryParameters: [
      stringArrayParam_('serials', normalizedSerials)
    ]
  });

  const rows = results.rows || [];
  const assetTypesBySerial = {};

  rows.forEach(function(row) {
    const serial = (row.f[0] || {}).v || '';
    const type = (row.f[1] || {}).v || '';
    if (serial) assetTypesBySerial[serial] = type;
  });

  return assetTypesBySerial;
}

/**
 * Frontend pre-check for checkout submissions.
 * Returns whether the user already holds any scanned asset type and therefore
 * needs a manager override before the transaction can continue.
 */
function getCheckoutOverrideRequirement(badgeId, scannedAssets) {
  const assets = (scannedAssets || [])
    .map(function(serial) { return normalizeId_(serial); })
    .filter(Boolean);

  if (assets.length === 0) {
    return {
      requiresOverride: false,
      duplicateTypes: [],
      currentHoldingsCount: 0,
      totalAfterTransaction: 0
    };
  }

  const currentHoldings = getUserCurrentHoldings(badgeId);
  const heldTypes = currentHoldings.map(function(holding) {
    return holding.type;
  });
  const assetTypesBySerial = getAssetTypesBySerial_(assets);

  const duplicateTypeSet = {};
  assets.forEach(function(serial) {
    const scannedType = assetTypesBySerial[serial];
    if (scannedType && heldTypes.indexOf(scannedType) !== -1) {
      duplicateTypeSet[scannedType] = true;
    }
  });

  const duplicateTypes = Object.keys(duplicateTypeSet).sort();

  return {
    requiresOverride: duplicateTypes.length > 0,
    duplicateTypes: duplicateTypes,
    currentHoldingsCount: currentHoldings.length,
    totalAfterTransaction: currentHoldings.length + assets.length
  };
}

function generateAssetId() {
  return 'AST-' + new Date().getTime();
}

function submitCountsToAssetManageCheckInOut(payload) {
  if (!payload) {
    throw new Error('Missing checkout payload.');
  }

  const badgeId = normalizeId_(payload.badgeId);
  const action = normalizeId_(payload.action);
  const assets = (payload.assets || [])
    .map(function(serial) { return normalizeId_(serial); })
    .filter(Boolean);

  if (!badgeId) {
    throw new Error('Badge ID is required.');
  }

  if (action !== 'Check In' && action !== 'Check Out') {
    throw new Error('A valid action is required.');
  }

  if (assets.length === 0) {
    throw new Error('Please scan at least one asset.');
  }

  const currentHoldings = getUserCurrentHoldings(badgeId);
  const heldSerials = currentHoldings.map(function(holding) {
    return holding.serial;
  });
  const heldTypes = currentHoldings.map(function(holding) {
    return holding.type;
  });

  let scannedAssetDetails = {};
  let overrideManagerId = '';

  if (action === 'Check In') {
    assets.forEach(function(serial) {
      if (heldSerials.indexOf(serial) === -1) {
        throw new Error('Ownership Error: Asset ' + serial + ' is not currently checked out to this employee.');
      }
    });
  }

  if (action === 'Check Out') {
    const totalAfterTransaction = currentHoldings.length + assets.length;
    if (totalAfterTransaction > 7) {
      throw new Error('Limit Exceeded: You already have ' + currentHoldings.length + ' assets. Max limit is 7.');
    }

    scannedAssetDetails = getAssetTypesBySerial_(assets);

    const duplicateTypeSet = {};
    assets.forEach(function(serial) {
      const scannedType = scannedAssetDetails[serial];
      if (!scannedType) {
        throw new Error('System Error: Serial ' + serial + ' not found in master inventory.');
      }

      if (heldTypes.indexOf(scannedType) !== -1) {
        duplicateTypeSet[scannedType] = true;
      }
    });

    const duplicateTypes = Object.keys(duplicateTypeSet).sort();
    if (duplicateTypes.length > 0) {
      if (!isValidManagerOverrideId_(payload.overrideManagerId)) {
        throw new Error(
          'Manager Override Required: Employee already holds asset type(s): '
          + duplicateTypes.join(', ')
          + '. Enter a valid manager ID to continue.'
        );
      }

      overrideManagerId = normalizeId_(payload.overrideManagerId);
    }
  }

  const rows = assets.map(function(serial) {
    let assetType = '';

    if (action === 'Check In') {
      const match = currentHoldings.find(function(holding) {
        return holding.serial === serial;
      });
      assetType = match ? match.type : 'Unknown';
    } else {
      assetType = scannedAssetDetails[serial] || 'Unknown';
    }

    return {
      json: {
        Asset_Number: generateAssetId(),
        Serial_Number: serial,
        Type: assetType,
        Status: action,
        User: badgeId,
        Name: normalizeId_(payload.employeeName),
        department: normalizeId_(payload.employeeDepartment),
        Last_Transaction: new Date().getTime() / 1000,
        Row_Identifier: Utilities.getUuid(),
        Override_Manager_ID: overrideManagerId || null,
        is_deleted: false
      }
    };
  });

  const insertStatus = BigQuery.Tabledata.insertAll(
    { rows: rows },
    PROJECT_ID,
    DATASET_ID,
    ASSET_TRANSACTION_TABLE
  );

  if (insertStatus.insertErrors && insertStatus.insertErrors.length > 0) {
    Logger.log('BigQuery insert errors: ' + JSON.stringify(insertStatus.insertErrors));
    throw new Error('Failed to update transaction logs. Please contact IT.');
  }

  return {
    success: true,
    rowsInserted: rows.length,
    overrideManagerId: overrideManagerId
  };
}
