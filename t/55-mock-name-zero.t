#!/usr/bin/env perl
use strict;
use warnings;
use Test::More;
use File::Temp qw( tempdir );
use File::Spec;

use lib 't/lib';

use IO::Async::Loop;
use IO::K8s::Api::Core::V1::ConfigMap;
use Net::Async::Kubernetes;
use MockTransport;

# karr k86: the name guards tested the name for truth, so a resource named
# "0" (a legal Kubernetes name) was refused with "name required for ...".
# The guard is defined-and-non-empty: "0" goes out as a request, while ''
# and undef still fail before any request reaches the transport.
#
# Mock-only: nothing here needs a cluster.

my $loop = IO::Async::Loop->new;

sub make_kube {
    MockTransport::reset();
    my $kube = Net::Async::Kubernetes->new(
        server      => { endpoint => 'https://mock.local' },
        credentials => { token => 'mock-token' },
        resource_map_from_cluster => 0,
    );
    MockTransport::install($kube);
    MockTransport::mock_duplex_session({ ok => 1, session => 'mock' });
    $loop->add($kube);
    return $kube;
}

my $tmp   = tempdir(CLEANUP => 1);
my $local = File::Spec->catfile($tmp, 'in.txt');
{ open my $fh, '>', $local or die $!; print {$fh} "x\n"; }
my $out = File::Spec->catfile($tmp, 'out.txt');

sub cm {
    my ($name) = @_;
    return IO::K8s::Api::Core::V1::ConfigMap->new(
        metadata => { namespace => 'default', defined $name ? (name => $name) : () },
    );
}

# label => sub { ($kube, $name) -> call returning a Future (or croaking) }
my @calls = (
    [ get          => sub { $_[0]->get('Pod', $_[1], namespace => 'default') } ],
    [ get_named    => sub { $_[0]->get('Pod', name => $_[1], namespace => 'default') } ],
    [ delete       => sub { $_[0]->delete('Pod', $_[1], namespace => 'default') } ],
    [ delete_obj   => sub { $_[0]->delete(cm($_[1])) } ],
    [ patch        => sub { $_[0]->patch('Pod', $_[1], namespace => 'default', patch => {}) } ],
    [ patch_status     => sub { $_[0]->patch_status('Pod', $_[1], namespace => 'default', patch => {}) } ],
    [ patch_obj        => sub { $_[0]->patch(cm($_[1]), patch => {}) } ],
    [ patch_status_obj => sub { $_[0]->patch_status(cm($_[1]), patch => {}) } ],
    [ update           => sub { $_[0]->update(cm($_[1])) } ],
    [ update_status    => sub { $_[0]->update_status(cm($_[1])) } ],
    [ ensure           => sub { $_[0]->ensure(cm($_[1])) } ],
    [ log              => sub { $_[0]->log('Pod', $_[1], namespace => 'default') } ],
    [ port_forward => sub { $_[0]->port_forward('Pod', $_[1], namespace => 'default', ports => [80]) } ],
    [ exec         => sub { $_[0]->exec('Pod', $_[1], namespace => 'default', command => ['sh']) } ],
    [ attach       => sub { $_[0]->attach('Pod', $_[1], namespace => 'default') } ],
    [ cp_to_pod    => sub { $_[0]->cp_to_pod('Pod', $_[1], namespace => 'default', local => $local, remote => '/tmp/x') } ],
    [ cp_from_pod  => sub { $_[0]->cp_from_pod('Pod', $_[1], namespace => 'default', remote => '/tmp/x', local => $out) } ],
);

sub run_call {
    my ($kube, $code, $name) = @_;
    my $before = scalar(my @l = MockTransport::request_log());
    my ($f, $croak, @warnings);
    {
        local $SIG{__WARN__} = sub { push @warnings, @_ };
        $f = eval { $code->($kube, $name) };
        $croak = $@;
    }
    my $after = scalar(my @l2 = MockTransport::request_log());
    my $msg = $croak ? $croak
        : ($f && $f->is_failed ? join(' ', map { defined $_ ? "$_" : '' } $f->failure) : '');
    $f->cancel if $f && !$f->is_ready;
    return ($after - $before, $msg, \@warnings);
}

subtest 'name "0" is a usable name' => sub {
    for my $case (@calls) {
        my ($label, $code) = @$case;
        my $kube = make_kube();
        MockTransport::mock_response('GET', '/api/v1/namespaces/default/pods/0', { kind => 'Pod' });
        MockTransport::mock_stream_chunks('/api/v1/namespaces/default/pods/0/log', ["a\n"], { complete => 1 });
        my ($requests, $msg) = run_call($kube, $code, '0');
        unlike($msg, qr/name required|must have metadata\.name/, "$label: \"0\" not refused as missing name");
        ok($requests >= 1, "$label: \"0\" reaches the transport");
    }
};

subtest 'empty and undef name fail before any request' => sub {
    for my $case (@calls) {
        my ($label, $code) = @$case;
        for my $name ('', undef) {
            my $kube = make_kube();
            my ($requests, $msg, $warnings) = run_call($kube, $code, $name);
            my $shown = defined $name ? "''" : 'undef';
            like($msg, qr/name required|must have metadata\.name|Invalid arguments|must be a string/,
                "$label($shown): refused");
            is($requests, 0, "$label($shown): no request sent");
            is_deeply($warnings, [], "$label($shown): no warning") unless defined $name;
        }
    }
};

subtest 'client update_status accepts the object name "0"' => sub {
    my $path = '/api/v1/namespaces/default/configmaps/0/status';
    my $response = {
        apiVersion => 'v1', kind => 'ConfigMap',
        metadata   => { name => '0', namespace => 'default', resourceVersion => '1' },
    };
    my $kube = make_kube();
    MockTransport::mock_response('PUT', $path, $response);
    my ($requests, $msg, $warnings) = run_call($kube,
        sub { $_[0]->update_status(cm($_[1])) }, '0');
    is($msg, '', '"0" succeeds');
    is($requests, 1, 'one request sent');
    is((MockTransport::last_request() || {})->{path}, $path, 'uses the name in the status path');
    is_deeply($warnings, [], '"0" emits no warning');

    for my $name ('', undef) {
        my $kube = make_kube();
        my ($requests, $msg, $warnings) = run_call($kube,
            sub { $_[0]->update_status(cm($_[1])) }, $name);
        my $shown = defined $name ? "''" : 'undef';
        like($msg, qr/object must have metadata\.name/, "$shown croaks");
        is($requests, 0, "$shown sends no request");
        is_deeply($warnings, [], "$shown emits no warning");
    }
};

subtest 'client ensure accepts the object name "0"' => sub {
    my $path = '/api/v1/namespaces/default/configmaps/0';
    my $response = {
        apiVersion => 'v1', kind => 'ConfigMap',
        metadata   => { name => '0', namespace => 'default', resourceVersion => '1' },
    };
    my $kube = make_kube();
    MockTransport::mock_response('GET', $path, $response);
    MockTransport::mock_response('PUT', $path, $response);
    my ($requests, $msg, $warnings) = run_call($kube,
        sub { $_[0]->ensure(cm($_[1])) }, '0');
    is($msg, '', '"0" succeeds');
    is($requests, 2, 'GET then PUT sent');
    is_deeply([ map { $_->{method} . ' ' . $_->{path} } MockTransport::request_log() ],
        [ "GET $path", "PUT $path" ], 'uses the name in both request paths');
    is_deeply($warnings, [], '"0" emits no warning');

    for my $name ('', undef) {
        my $kube = make_kube();
        my ($requests, $msg, $warnings) = run_call($kube,
            sub { $_[0]->ensure(cm($_[1])) }, $name);
        my $shown = defined $name ? "''" : 'undef';
        like($msg, qr/object must have metadata\.name/, "$shown croaks");
        is($requests, 0, "$shown sends no request");
        is_deeply($warnings, [], "$shown emits no warning");
    }
};

subtest 'client object-form patch_status accepts the object name "0"' => sub {
    my $path = '/api/v1/namespaces/default/configmaps/0/status';
    my $response = {
        apiVersion => 'v1', kind => 'ConfigMap',
        metadata   => { name => '0', namespace => 'default', resourceVersion => '1' },
    };
    my $kube = make_kube();
    MockTransport::mock_response('PATCH', $path, $response);
    my ($requests, $msg, $warnings) = run_call($kube,
        sub { $_[0]->patch_status(cm($_[1]), patch => {}) }, '0');
    is($msg, '', '"0" succeeds');
    is($requests, 1, 'one request sent');
    is((MockTransport::last_request() || {})->{path}, $path, 'uses the name in the status path');
    is_deeply($warnings, [], '"0" emits no warning');

    for my $name ('', undef) {
        my $kube = make_kube();
        my ($requests, $msg, $warnings) = run_call($kube,
            sub { $_[0]->patch_status(cm($_[1]), patch => {}) }, $name);
        my $shown = defined $name ? "''" : 'undef';
        like($msg, qr/object must have metadata\.name/, "$shown fails");
        is($requests, 0, "$shown sends no request");
        is_deeply($warnings, [], "$shown emits no warning");
    }
};

subtest 'controller update_status accepts the object name "0"' => sub {
    my $path = '/api/v1/namespaces/default/configmaps/0/status';
    my $response = {
        apiVersion => 'v1', kind => 'ConfigMap',
        metadata   => { name => '0', namespace => 'default', resourceVersion => '1' },
    };
    my $kube = make_kube();
    my $controller = $kube->controller(on_reconcile => sub { return });
    MockTransport::mock_response('PUT', $path, $response);
    my ($requests, $msg, $warnings) = run_call($kube,
        sub { $controller->update_status(cm($_[1])) }, '0');
    is($msg, '', '"0" succeeds');
    is($requests, 1, 'one request sent');
    is((MockTransport::last_request() || {})->{path}, $path, 'uses the name in the status path');
    is_deeply($warnings, [], '"0" emits no warning');

    for my $name ('', undef) {
        my ($requests, $msg, $warnings) = run_call($kube,
            sub { $controller->update_status(cm($_[1])) }, $name);
        my $shown = defined $name ? "''" : 'undef';
        like($msg, qr/object must have metadata\.name/, "$shown fails the Future");
        is($requests, 0, "$shown sends no request");
        is_deeply($warnings, [], "$shown emits no warning");
    }
    $controller->remove_from_parent;
};

subtest 'port_forward_listen passes "0" after a local connection' => sub {
    my $kube = make_kube();
    my $listener = eval {
        $kube->port_forward_listen('Pod', '0',
            namespace => 'default', ports => { 0 => 8080 })->get;
    };
    is($@, '', 'listener starts');
    ok($listener, 'listener returned') or return;

    my $client = eval {
        $loop->connect(
            host => '127.0.0.1', service => $listener->port_for(8080), socktype => 'stream',
        )->get;
    };
    is($@, '', 'local client connects');
    ok($client, 'local connection returned') or do {
        $listener->stop;
        return;
    };
    my @log = MockTransport::request_log();
    for (1 .. 20) {
        last if @log;
        $loop->loop_once(0.05);
        @log = MockTransport::request_log();
    }
    ok(@log, 'the local connection opens a mock transport request');
    my $request = $log[-1] || {};
    is($request->{method}, 'GET', 'the request is a GET');
    is($request->{path}, '/api/v1/namespaces/default/pods/0/portforward',
        'the mock transport receives name "0"');
    close $client;
    $loop->loop_once(0.05);
    $listener->stop;

    for my $name ('', undef) {
        my $kube = make_kube();
        my ($requests, $msg, $warnings) = run_call($kube,
            sub { $_[0]->port_forward_listen('Pod', $_[1], ports => { 0 => 8080 }) }, $name);
        my $shown = defined $name ? "''" : 'undef';
        like($msg, qr/name required for port_forward_listen/, "$shown fails");
        is($requests, 0, "$shown sends no request");
        is_deeply($warnings, [], "$shown emits no warning");
    }
};

done_testing;
