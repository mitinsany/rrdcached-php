<?php

declare(strict_types=1);

namespace RrdCached;

/** RRD consolidation functions; availability of an RRA is checked by the daemon. */
enum ConsolidationFunction: string
{
    case AVERAGE = 'AVERAGE';
    case MIN = 'MIN';
    case MAX = 'MAX';
    case LAST = 'LAST';
    case HWPREDICT = 'HWPREDICT';
    case MHWPREDICT = 'MHWPREDICT';
    case SEASONAL = 'SEASONAL';
    case DEVSEASONAL = 'DEVSEASONAL';
    case DEVPREDICT = 'DEVPREDICT';
    case FAILURES = 'FAILURES';
}
